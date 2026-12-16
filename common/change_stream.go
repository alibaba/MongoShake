package utils

import (
	"context"
	"fmt"
	"go.mongodb.org/mongo-driver/v2/bson"
	"sort"
	"time"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

const (
	contextTimeout      = 60 * time.Second
	changeStreamTimeout = 24 // hours
)

type ChangeStreamConn struct {
	Client    *mongo.Client
	CsHandler *mongo.ChangeStream
	Ops       *options.ChangeStreamOptionsBuilder
	ctx       context.Context
	conn      *MongoCommunityConn
}

func NewChangeStreamConn(src string,
	mode string,
	fullDoc bool,
	specialDb string,
	filterFunc func(name string) bool,
	watchStartTime interface{},
	batchSize int32,
	sourceDbVersion string,
	sslRootFile string) (*ChangeStreamConn, error) {
	return NewChangeStreamConnWithTLS(src, mode, fullDoc, specialDb, filterFunc, watchStartTime,
		batchSize, sourceDbVersion, MongoTLSConfig{RootCAFile: sslRootFile})
}

func NewChangeStreamConnWithTLS(src string,
	mode string,
	fullDoc bool,
	specialDb string,
	filterFunc func(name string) bool,
	watchStartTime interface{},
	batchSize int32,
	sourceDbVersion string,
	tlsConfig MongoTLSConfig) (*ChangeStreamConn, error) {

	conn, err := NewMongoCommunityConnWithTLS(src, mode, true, ReadWriteConcernMajority, "", tlsConfig)
	if err != nil {
		return nil, fmt.Errorf("NewChangeStreamConn source[%v %v] build connection failed: %v",
			SafeMongoTargetForURL(src), mode, err)
	}

	waitTime := changeStreamTimeout * time.Hour // hours
	ops := options.ChangeStream().SetBatchSize(batchSize).SetMaxAwaitTime(waitTime)
	if watchStartTime != nil {
		if val, ok := watchStartTime.(int64); ok {
			if (val >> 32) > 1 {
				startTime := &bson.Timestamp{
					T: uint32(val >> 32),
					I: uint32(val & Int32max),
				}
				ops.SetStartAtOperationTime(startTime)
			}
		} else {
			// ResumeToken，sourceDbVersion >= 4.2 use StartAfter, < 4.2 use ResumeAfter
			if bigger, _ := GetAndCompareVersion(nil, "4.2.0", sourceDbVersion); bigger {
				ops.SetStartAfter(watchStartTime)
			} else {
				ops.SetResumeAfter(watchStartTime)
			}
		}
	}

	if fullDoc {
		ops.SetFullDocument(options.UpdateLookup)
	}

	var csHandler *mongo.ChangeStream
	if specialDb == VarSpecialSourceDBFlagAliyunServerless {
		_, dbs, err := GetDbNamespaceWithTLS(src, filterFunc, tlsConfig)
		if err != nil {
			return nil, fmt.Errorf("GetDbNamespace failed: %v", err)
		}
		dbList := make([]string, 0, len(dbs))
		for name := range dbs {
			dbList = append(dbList, name)
		}
		sort.Strings(dbList)

		if len(dbList) == 0 {
			return nil, fmt.Errorf("db list is empty")
		}

		// TODO(jianyou) deprecate aliyun_serverless
		//ops.SetMultiDbSelections("(" + strings.Join(dbList, "|") + ")")

		l.Logger.Infof("change stream options with aliyun_serverless: %v", printCsOption(ops))
		// csHandler, err = client.Database("non-exist-database-shake").Watch(ctx, mongo.Pipeline{}, ops)
		csHandler, err = conn.Client.Database("serverless-shake-fake-db").
			Collection("serverless-shake-fake-collection").
			Watch(conn.ctx, mongo.Pipeline{}, ops)
		// csHandler, err = client.Database(dbList[0]).Collection("serverless-shake-fake-collection").Watch(ctx, mongo.Pipeline{}, ops)
		if err != nil {
			conn.Close()
			return nil, fmt.Errorf("client[%v] create change stream handler failed[%v]", SafeMongoTargetForURL(src), err)
		}
	} else {
		l.Logger.Infof("new change stream with options: %v", printCsOption(ops))

		csHandler, err = conn.Client.Watch(conn.ctx, mongo.Pipeline{}, ops)
		if err != nil {
			conn.Close()
			l.Logger.Errorf("client[%v] create change stream handler failed[%v]", SafeMongoTargetForURL(src), err)
			return nil, fmt.Errorf("client[%v] create change stream handler failed[%v]", SafeMongoTargetForURL(src), err)
		}
	}

	return &ChangeStreamConn{
		Client:    conn.Client,
		CsHandler: csHandler,
		Ops:       ops,
		ctx:       conn.ctx,
		conn:      conn,
	}, nil
}

func (csc *ChangeStreamConn) Close() {
	if csc.CsHandler != nil {
		_ = csc.CsHandler.Close(csc.ctx)
		csc.CsHandler = nil
	}

	// 关闭ChangeStream时，同时关闭NewMongoCommunityConn连接
	if csc.conn != nil {
		csc.conn.Close()
	}
	if csc.Client != nil {
		csc.Client = nil
	}
}

func (csc *ChangeStreamConn) IsNotNil() bool {
	return csc != nil && csc.Client != nil && csc.CsHandler != nil
}

func (csc *ChangeStreamConn) GetNext() (bool, []byte) {
	if ok := csc.CsHandler.Next(csc.ctx); !ok {
		return false, nil
	}
	return true, csc.CsHandler.Current
}

func (csc *ChangeStreamConn) TryNext() (bool, []byte) {
	if ok := csc.CsHandler.TryNext(csc.ctx); !ok {
		return false, nil
	}
	return true, csc.CsHandler.Current
}

func (csc *ChangeStreamConn) ResumeToken() interface{} {
	out := csc.CsHandler.ResumeToken()
	if len(out) == 0 {
		return nil
	}
	return out
}

func printCsOption(builder *options.ChangeStreamOptionsBuilder) string {
	// v2's options.ChangeStream() returns a builder that holds setters instead of
	// the resolved struct, so replay them to read the values back. Every setter
	// NewChangeStreamConn uses returns nil unconditionally (v2.10.1
	// mongo/options/changestreamoptions.go), so there is no error to act on.
	ops := &options.ChangeStreamOptions{}
	for _, set := range builder.List() {
		_ = set(ops)
	}
	var ret string
	if ops.BatchSize != nil {
		ret = fmt.Sprintf("%v BatchSize[%v]", ret, *ops.BatchSize)
	}
	if ops.Collation != nil {
		ret = fmt.Sprintf("%v Collation[%v]", ret, *ops.Collation)
	}
	if ops.FullDocument != nil {
		ret = fmt.Sprintf("%v FullDocument[%v]", ret, *ops.FullDocument)
	}
	if ops.MaxAwaitTime != nil {
		ret = fmt.Sprintf("%v MaxAwaitTime[%v]", ret, *ops.MaxAwaitTime)
	}
	if ops.ResumeAfter != nil {
		ret = fmt.Sprintf("%v ResumeAfter[%v]", ret, ops.ResumeAfter)
	}
	if ops.StartAtOperationTime != nil {
		ret = fmt.Sprintf("%v StartAtOperationTime[%v]", ret, *ops.StartAtOperationTime)
	}
	if ops.StartAfter != nil {
		ret = fmt.Sprintf("%v StartAfter[%v]", ret, ops.StartAfter)
	}

	return ret
}
