package executor

import (
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/bsontype"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
)

func seedViewlessMetaForTest(conn *utils.MongoCommunityConn, db, coll, typ string) {
	ResetTimeseriesMetaCacheForTest()
	gen := currentMetaGen()
	key := targetTopoKey(conn)
	tsMetaStore.Lock()
	tsMetaStore.topo[key] = targetTopoInfo{FCVKnown: true, ViewlessMode: true}
	tsMetaStore.colls[targetCollKey(conn, db, coll)] = collMetaEntry{
		gen:  gen,
		info: collMetaInfo{Exists: true, Type: typ},
	}
	tsMetaStore.Unlock()
}

func TestViewlessUnitRawUpdateReplacementMatchedZero(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("matched zero", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client}
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(0)}))
		err := rawUpdateReplacement(conn, "db", "ts",
			bson.D{{Key: "_id", Value: int32(1)}},
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "x", Value: int32(2)}}, false)
		require.Error(mt, err)
		assert.Contains(mt, err.Error(), "matched 0")
	})
}

func TestViewlessUnitCommandWriterRawMetadata(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("command metadata", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://viewless-mock"}
		seedViewlessMetaForTest(conn, "db", "ts", "timeseries")
		defer ResetTimeseriesMetaCacheForTest()
		rec, _ := lazyRecord(mt, "i", bson.D{{Key: "_id", Value: int32(1)}})
		mt.AddMockResponses(mtest.CreateSuccessResponse())
		cw := &CommandWriter{conn: conn}
		metadata := bson.E{Key: "g", Value: "gid-1"}
		err := cw.doInsert("db", "ts", metadata, []*OplogRecord{rec}, false)
		require.NoError(mt, err)
		found := false
		for _, ev := range mt.GetAllStartedEvents() {
			if ev.CommandName != "insert" {
				continue
			}
			found = true
			rawVal, err := ev.Command.LookupErr("rawData")
			require.NoError(mt, err)
			assert.Equal(mt, bsontype.Boolean, rawVal.Type)
			assert.True(mt, rawVal.Boolean())
			gVal, err := ev.Command.LookupErr("g")
			require.NoError(mt, err)
			assert.Equal(mt, "gid-1", gVal.StringValue())
			_, err = ev.Command.LookupErr("bypassDocumentValidation")
			assert.Error(mt, err, "raw viewless insert must not send bypassDocumentValidation")
		}
		assert.True(mt, found)
	})
}

func TestViewlessUnitBulkDuplicateStrategy(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("strategy error", func(mt *mtest.T) {
		old := conf.Options
		defer func() { conf.Options = old }()
		conf.Options = conf.Configuration{IncrSyncExecutorDupKeyStrategy: utils.VarIncrSyncExecutorDupKeyStrategyError}
		conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://viewless-mock"}
		seedViewlessMetaForTest(conn, "db", "ts", "timeseries")
		defer ResetTimeseriesMetaCacheForTest()
		rec, _ := lazyRecord(mt, "i", bson.D{{Key: "_id", Value: int32(1)}})
		mt.AddMockResponses(mtest.CreateWriteErrorsResponse(mtest.WriteError{
			Index: 0, Code: 11000, Message: "E11000 index: _id_ dup key: { _id: 1 }",
		}))
		bw := &BulkWriter{conn: conn}
		err := bw.doInsert("db", "ts", bson.E{}, []*OplogRecord{rec}, false)
		require.Error(mt, err)
	})
	mt.Run("strategy ignore", func(mt *mtest.T) {
		old := conf.Options
		defer func() { conf.Options = old }()
		conf.Options = conf.Configuration{IncrSyncExecutorDupKeyStrategy: utils.VarIncrSyncExecutorDupKeyStrategyIgnore, IncrSyncConflictWriteTo: NoDumpConflict}
		conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://viewless-mock"}
		seedViewlessMetaForTest(conn, "db", "ts", "timeseries")
		defer ResetTimeseriesMetaCacheForTest()
		rec, _ := lazyRecord(mt, "i", bson.D{{Key: "_id", Value: int32(1)}})
		mt.AddMockResponses(mtest.CreateWriteErrorsResponse(mtest.WriteError{
			Index: 0, Code: 11000, Message: "E11000 index: _id_ dup key: { _id: 1 }",
		}))
		bw := &BulkWriter{conn: conn}
		err := bw.doInsert("db", "ts", bson.E{}, []*OplogRecord{rec}, false)
		require.NoError(mt, err)
	})
}

func TestViewlessUnitCommandWriterSkipIdDup(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("skip _id duplicate", func(mt *mtest.T) {
		old := conf.Options
		defer func() { conf.Options = old }()
		conf.Options = conf.Configuration{
			IncrSyncExecutorDupKeyStrategy: utils.VarIncrSyncExecutorDupKeyStrategySkip,
			IncrSyncConflictWriteTo:        NoDumpConflict,
		}
		conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://viewless-mock"}
		seedViewlessMetaForTest(conn, "db", "ts", "timeseries")
		defer ResetTimeseriesMetaCacheForTest()
		rec, _ := lazyRecord(mt, "i", bson.D{{Key: "_id", Value: int32(1)}})
		mt.AddMockResponses(mtest.CreateWriteErrorsResponse(mtest.WriteError{
			Index: 0, Code: 11000, Message: "E11000 index: _id_ dup key: { _id: 1 }",
		}))
		cw := &CommandWriter{conn: conn}
		err := cw.doInsert("db", "ts", bson.E{}, []*OplogRecord{rec}, false)
		require.NoError(mt, err)
	})
}

func TestViewlessUnitViewlessUpdateErrorNotIgnored(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	for _, kind := range []string{"single", "command"} {
		mt.Run(kind, func(mt *mtest.T) {
			conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://viewless-mock"}
			seedViewlessMetaForTest(conn, "db", "ts", "timeseries")
			defer ResetTimeseriesMetaCacheForTest()
			rec, _ := lazyRecord(mt, "u", bson.D{
				{Key: "$v", Value: int32(2)},
				{Key: "diff", Value: bson.D{{Key: "sdata", Value: bson.D{{Key: "b", Value: bson.D{{Key: "x", Value: bson.D{{Key: "o", Value: int32(1)}, {Key: "d", Value: []byte{1}}}}}}}}}},
			})
			rec.original.partialLog.Namespace = "db.ts"
			rec.original.partialLog.IsTimeseries = true
			mt.AddMockResponses(mtest.CreateCommandErrorResponse(mtest.CommandError{
				Code: 28, Message: "Cannot create field 'x' in element",
			}))
			var err error
			if kind == "single" {
				sw := &SingleWriter{conn: conn, fullFinishTs: math.MaxInt64}
				err = sw.doUpdate("db", "ts", bson.E{}, []*OplogRecord{rec}, false)
			} else {
				cw := &CommandWriter{conn: conn, fullFinishTs: math.MaxInt64}
				err = cw.doUpdate("db", "ts", bson.E{}, []*OplogRecord{rec}, false)
			}
			require.Error(mt, err)
			var cmdErr mongo.CommandError
			assert.ErrorAs(mt, err, &cmdErr)
		})
	}
}

func TestViewlessUnitMetaCacheURLIsolation(t *testing.T) {
	ResetTimeseriesMetaCacheForTest()
	defer ResetTimeseriesMetaCacheForTest()
	gen := currentMetaGen()
	conn1 := &utils.MongoCommunityConn{URL: "mongodb://target1"}
	conn2 := &utils.MongoCommunityConn{URL: "mongodb://target2"}
	tsMetaStore.Lock()
	tsMetaStore.colls[targetCollKey(conn1, "db", "ts")] = collMetaEntry{gen: gen, info: collMetaInfo{Exists: true, Type: "timeseries"}}
	tsMetaStore.colls[targetCollKey(conn2, "db", "ts")] = collMetaEntry{gen: gen, info: collMetaInfo{Exists: true, Type: "collection"}}
	tsMetaStore.Unlock()

	meta1, err := fetchCollectionMeta(conn1, "db", "ts")
	require.NoError(t, err)
	meta2, err := fetchCollectionMeta(conn2, "db", "ts")
	require.NoError(t, err)
	assert.Equal(t, "timeseries", meta1.Type)
	assert.Equal(t, "collection", meta2.Type)
}

func TestViewlessUnitRawUpdateOnInsertDupIgnore(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("ignore duplicate", func(mt *mtest.T) {
		old := conf.Options
		defer func() { conf.Options = old }()
		conf.Options = conf.Configuration{
			IncrSyncExecutorDupKeyStrategy: utils.VarIncrSyncExecutorDupKeyStrategyIgnore,
			IncrSyncConflictWriteTo:        NoDumpConflict,
		}
		conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://viewless-mock"}
		seedViewlessMetaForTest(conn, "db", "ts", "timeseries")
		defer ResetTimeseriesMetaCacheForTest()
		rec, _ := lazyRecord(mt, "i", bson.D{{Key: "_id", Value: int32(1)}})
		mt.AddMockResponses(mtest.CreateWriteErrorsResponse(mtest.WriteError{
			Index: 0, Code: 11000, Message: "E11000 index: _id_ dup key: { _id: 1 }",
		}))
		err := rawUpdateOnInsert(conn, "db", "ts", rec, true, 0)
		require.NoError(mt, err)
	})
}

func TestViewlessUnitDupSkipAllowed(t *testing.T) {
	old := conf.Options
	defer func() { conf.Options = old }()
	conf.Options = conf.Configuration{
		IncrSyncExecutorDupKeyStrategy: utils.VarIncrSyncExecutorDupKeyStrategySkip,
		IncrSyncExecutorDupKeySkipRulesMap: map[string]map[string]struct{}{
			"db.ts": {"allowed_1": {}},
		},
	}
	idDup := mongo.WriteException{WriteErrors: mongo.WriteErrors{{Index: 0, Code: 11000, Message: "E11000 index: _id_ dup key"}}}
	assert.True(t, viewlessDupSkipAllowed("db", "ts", idDup, []int{0}))
	allowed := mongo.WriteException{WriteErrors: mongo.WriteErrors{{Index: 0, Code: 11000, Message: "E11000 index: allowed_1 dup key"}}}
	assert.True(t, viewlessDupSkipAllowed("db", "ts", allowed, []int{0}))
	denied := mongo.WriteException{WriteErrors: mongo.WriteErrors{{Index: 0, Code: 11000, Message: "E11000 index: other_1 dup key"}}}
	assert.False(t, viewlessDupSkipAllowed("db", "ts", denied, []int{0}))
}

func TestViewlessUnitMixedWriteExceptionNotFatal(t *testing.T) {
	mixed := mongo.WriteException{WriteErrors: mongo.WriteErrors{
		{Index: 0, Code: 11000, Message: "dup"},
		{Index: 1, Code: 13, Message: "not authorized"},
	}}
	assert.False(t, isDeterministicCommandError(mixed))
	assert.False(t, isFatalError(classifyTargetError(mixed)))
	assert.True(t, isDeterministicCommandError(mongo.CommandError{Code: 13, Message: "not authorized"}))
}

func TestViewlessUnitOuterApplyOpsClassification(t *testing.T) {
	inner := bson.D{{Key: "op", Value: "u"}, {Key: "ns", Value: "db.ts"}, {Key: "o2", Value: bson.D{{Key: "_id", Value: 1}}},
		{Key: "o", Value: bson.D{{Key: "$v", Value: int32(2)}}}}
	pLog := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation: "c", Namespace: "admin.$cmd",
		Object: bson.D{{Key: "applyOps", Value: bson.A{inner}}},
	}}
	kind, err := classifyTimeseriesOp(pLog, "admin", "", targetTopoInfo{FCVKnown: true, ViewlessMode: true},
		lookupFromMap(map[string]collMetaInfo{"db.ts": {Exists: true, Type: "timeseries"}}))
	require.NoError(t, err)
	assert.Equal(t, tsKindViewless, kind)

	_, err = classifyTimeseriesOp(pLog, "admin", "", targetTopoInfo{FCVKnown: true, ViewlessMode: true, IsMongos: true},
		lookupFromMap(map[string]collMetaInfo{"db.ts": {Exists: true, Type: "timeseries"}}))
	assert.True(t, isFatalError(err))
}

func TestViewlessUnitFetchTopoFCVErrorDeferred(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("unauthorized fcv deferred", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://fcv-mock"}
		helloResp := mtest.CreateSuccessResponse(bson.E{Key: "maxWireVersion", Value: int32(25)})
		mt.AddMockResponses(helloResp,
			mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 13, Message: "not authorized"}))
		topo, err := fetchTargetTopo(conn)
		require.NoError(mt, err)
		assert.False(mt, topo.FCVKnown)
		assert.Contains(mt, topo.FCVErr, "not authorized")
		// Ordinary CRUD stays normal; unmarked timeseries target fails loud.
		ordinary := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.plain"}}
		kind, err := classifyTimeseriesOp(ordinary, "db", "plain", topo, lookupFromMap(nil))
		require.NoError(mt, err)
		assert.Equal(mt, tsKindNormal, kind)
		_, err = classifyTimeseriesOp(ordinary, "db", "ts", topo,
			lookupFromMap(map[string]collMetaInfo{"db.ts": {Exists: true, Type: "timeseries"}}))
		assert.True(mt, isFatalError(err))
	})
	mt.Run("parse fcv deferred", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://fcv-mock-parse"}
		helloResp := mtest.CreateSuccessResponse(bson.E{Key: "maxWireVersion", Value: int32(25)})
		fcvResp := mtest.CreateSuccessResponse(bson.E{Key: "featureCompatibilityVersion", Value: bson.D{{Key: "version", Value: int32(9)}}})
		mt.AddMockResponses(helloResp, fcvResp)
		topo, err := fetchTargetTopo(conn)
		require.NoError(mt, err)
		assert.False(mt, topo.FCVKnown)
		assert.NotEmpty(mt, topo.FCVErr)
	})
	mt.Run("getParameter command not found deferred", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://legacy-mock"}
		helloResp := mtest.CreateSuccessResponse(bson.E{Key: "maxWireVersion", Value: int32(25)})
		mt.AddMockResponses(helloResp,
			mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 59, Message: "no such command: getParameter"}))
		topo, err := fetchTargetTopo(conn)
		require.NoError(mt, err)
		assert.False(mt, topo.FCVKnown)
		assert.NotEmpty(mt, topo.FCVErr)
	})
}

func TestViewlessUnitRunCommandApplyOpsErrorPropagates(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("applyOps error", func(mt *mtest.T) {
		pLog := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
			Operation: "c", Namespace: "db.$cmd",
			Object: bson.D{{Key: "applyOps", Value: bson.A{
				bson.D{{Key: "op", Value: "u"}, {Key: "ns", Value: "db.missing"},
					{Key: "o2", Value: bson.D{{Key: "_id", Value: int32(1)}}},
					{Key: "o", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "x", Value: int32(1)}}}}}},
			}}},
		}}
		mt.AddMockResponses(mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 26, Message: "ns not found"}))
		err := RunCommand("db", "applyOps", pLog, mt.Client)
		require.Error(mt, err)
	})
}
