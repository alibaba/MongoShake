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
		assert.True(mt, isFatalError(err), "matched zero must be fatal, not retried or ignored")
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

func TestViewlessUnitRawWriteDeterministicErrorWithWriteConcern(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("badvalue plus write concern is fatal", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://viewless-mock"}
		resp := mtest.CreateWriteErrorsResponse(mtest.WriteError{
			Index: 0, Code: 2, Message: "BadValue",
		})
		resp = append(resp, bson.E{Key: "writeConcernError", Value: bson.D{
			{Key: "code", Value: 64}, {Key: "errmsg", Value: "waiting for replication timed out"},
		}})
		mt.AddMockResponses(resp)
		err := rawInsertDocs(conn, "db", "ts", []bson.D{bson.D{{Key: "_id", Value: int32(1)}}}, true)
		require.Error(mt, err)
		assert.True(mt, isFatalError(err), "deterministic write error must not be retried because of write-concern")
		assert.Contains(mt, err.Error(), "deterministic target error")
		assert.Contains(mt, err.Error(), "write concern error")
	})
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
	mt.Run("error strategy propagates compensation duplicate", func(mt *mtest.T) {
		old := conf.Options
		defer func() { conf.Options = old }()
		conf.Options = conf.Configuration{
			IncrSyncExecutorDupKeyStrategy: utils.VarIncrSyncExecutorDupKeyStrategyError,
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
		require.Error(mt, err)
		assert.True(mt, utils.DuplicateKey(err), "strict duplicate strategy must propagate duplicate-key error")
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
		{Index: 1, Code: 121, Message: "document failed validation"},
	}}
	assert.False(t, isDeterministicCommandError(mixed))
	assert.False(t, isFatalError(classifyTargetError(mixed)))

	deterministic := mongo.WriteException{WriteErrors: mongo.WriteErrors{
		{Index: 0, Code: 13, Message: "not authorized"},
	}}
	assert.False(t, isDeterministicCommandError(deterministic),
		"structured batch classification stays conservative for mixed-error handling")
	err := classifyTargetError(deterministic)
	assert.True(t, isFatalError(err), "deterministic per-record write errors must become fatal")
	assert.Contains(t, err.Error(), "deterministic target error")

	dupOnly := mongo.WriteException{WriteErrors: mongo.WriteErrors{
		{Index: 0, Code: 11000, Message: "dup"},
	}}
	assert.False(t, isFatalError(classifyTargetError(dupOnly)))
	assert.True(t, isDeterministicCommandError(mongo.CommandError{Code: 13, Message: "not authorized"}))

	// A deterministic per-record error must still become fatal when the same
	// response also carries a write-concern failure.
	both := mongo.WriteException{
		WriteErrors:       mongo.WriteErrors{{Index: 0, Code: 2, Message: "BadValue"}},
		WriteConcernError: &mongo.WriteConcernError{Code: 64, Message: "waiting for replication timed out"},
	}
	err = classifyTargetError(both)
	assert.True(t, isFatalError(err), "deterministic write error must win over write-concern retry")
	assert.Contains(t, err.Error(), "deterministic target error")
	assert.Contains(t, err.Error(), "write concern error", "both error classes must remain visible for diagnosis")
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

	// A flagged outer applyOps must fail loud on any non-viewless target even
	// when its transaction-inner ops omit isTimeseries.
	flagged := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation: "c", Namespace: "admin.$cmd", IsTimeseries: true,
		Object: bson.D{{Key: "applyOps", Value: bson.A{inner}}},
	}}
	_, err = classifyTimeseriesOp(flagged, "admin", "", targetTopoInfo{FCVKnown: true, ViewlessMode: false},
		lookupFromMap(nil))
	require.Error(t, err)
	assert.True(t, isFatalError(err))
	assert.Contains(t, err.Error(), "requires a viewless target")

	_, err = classifyTimeseriesOp(flagged, "admin", "", targetTopoInfo{FCVKnown: false, IsMongos: true},
		lookupFromMap(nil))
	require.Error(t, err)
	assert.True(t, isFatalError(err))
	assert.Contains(t, err.Error(), "mongos")

	_, err = classifyTimeseriesOp(flagged, "admin", "", targetTopoInfo{FCVKnown: false, FCVErr: "denied"},
		lookupFromMap(nil))
	require.Error(t, err)
	assert.True(t, isFatalError(err))
	assert.Contains(t, err.Error(), "cannot determine target FCV")

	// Unpacked inner ops carry the independent requirement flag without
	// IsTimeseries; on a viewless target they use normal collection metadata
	// rather than being forced onto the timeseries path.
	reqInner := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation: "i", Namespace: "db.ts", RequiresViewlessTarget: true,
	}}
	for _, topo := range []targetTopoInfo{
		{FCVKnown: true, ViewlessMode: false},
		{FCVKnown: false, IsMongos: true},
		{FCVKnown: false, FCVErr: "denied"},
	} {
		_, err = classifyTimeseriesOp(reqInner, "db", "ts", topo, lookupFromMap(nil))
		require.Error(t, err)
		assert.True(t, isFatalError(err), "topo=%+v", topo)
	}
	kind, err = classifyTimeseriesOp(reqInner, "db", "ts", targetTopoInfo{FCVKnown: true, ViewlessMode: true},
		lookupFromMap(map[string]collMetaInfo{"db.ts": {Exists: true, Type: "timeseries"}}))
	require.NoError(t, err)
	assert.Equal(t, tsKindViewless, kind)
	reqPlain := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation: "i", Namespace: "db.plain", RequiresViewlessTarget: true,
	}}
	kind, err = classifyTimeseriesOp(reqPlain, "db", "plain", targetTopoInfo{FCVKnown: true, ViewlessMode: true},
		lookupFromMap(map[string]collMetaInfo{"db.plain": {Exists: true, Type: "collection"}}))
	require.NoError(t, err)
	assert.Equal(t, tsKindNormal, kind, "mixed ordinary inner ops must not be forced to timeseries replay")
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

func TestViewlessUnitPreTimeseriesWireVersionSkipsProbes(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("mongo 3.6 legacy target", func(mt *mtest.T) {
		ResetTimeseriesMetaCacheForTest()
		defer ResetTimeseriesMetaCacheForTest()
		conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://legacy36-mock"}
		// Only the hello handshake is mocked: any getParameter or listCollections
		// probe would consume the missing scripted response and fail the test.
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "maxWireVersion", Value: int32(6)}))
		topo, err := fetchTargetTopo(conn)
		require.NoError(mt, err)
		assert.True(mt, topo.FCVKnown)
		assert.False(mt, topo.ViewlessMode)

		lookupCalled := false
		ordinary := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "i", Namespace: "db.plain"}}
		kind, err := classifyTimeseriesOp(ordinary, "db", "plain", topo,
			func(string, string) (collMetaInfo, error) {
				lookupCalled = true
				return collMetaInfo{}, nil
			})
		require.NoError(mt, err)
		assert.Equal(mt, tsKindNormal, kind)
		assert.False(mt, lookupCalled, "pre-5.0 target must not issue listCollections")

		flagged := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
			Operation: "u", Namespace: "db.ts", IsTimeseries: true,
		}}
		_, err = classifyTimeseriesOp(flagged, "db", "ts", topo, lookupFromMap(nil))
		assert.True(mt, isFatalError(err))
	})
}

func TestViewlessUnitRenameReplayIdempotent(t *testing.T) {
	viewlessTopo := targetTopoInfo{ViewlessMode: true, FCVKnown: true}
	rename := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation: "c", Namespace: "db.$cmd", IsTimeseries: true,
		Object: bson.D{{Key: "renameCollection", Value: "db.old"}, {Key: "to", Value: "db.new"}},
	}}
	// First replay: source exists, dest missing.
	kind, err := classifyTimeseriesOp(rename, "admin", "$cmd", viewlessTopo,
		lookupFromMap(map[string]collMetaInfo{"db.old": {Exists: true, Type: "timeseries"}}))
	require.NoError(t, err)
	assert.Equal(t, tsKindViewless, kind)
	// Replay after success is ambiguous: old gone + new timeseries could also be
	// an unrelated collection occupying the destination name; refuse confidently.
	_, err = classifyTimeseriesOp(rename, "admin", "$cmd", viewlessTopo,
		lookupFromMap(map[string]collMetaInfo{"db.new": {Exists: true, Type: "timeseries"}}))
	assert.True(t, isFatalError(err))
	assert.Contains(t, err.Error(), "cannot confirm")
	// Destination mismatch is still fatal.
	_, err = classifyTimeseriesOp(rename, "admin", "$cmd", viewlessTopo,
		lookupFromMap(map[string]collMetaInfo{"db.new": {Exists: true, Type: "collection"}}))
	assert.True(t, isFatalError(err))
}

func TestViewlessUnitDeleteMissingTargetNormal(t *testing.T) {
	topo := targetTopoInfo{ViewlessMode: true, FCVKnown: true}
	for _, op := range []string{"i", "u", "d"} {
		pLog := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: op, Namespace: "db.missing"}}
		kind, err := classifyTimeseriesOp(pLog, "db", "missing", topo, lookupFromMap(nil))
		require.NoError(t, err, "op=%s", op)
		assert.Equal(t, tsKindNormal, kind, "op=%s", op)
	}
	flagged := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "d", Namespace: "db.missing", IsTimeseries: true}}
	_, err := classifyTimeseriesOp(flagged, "db", "missing", topo, lookupFromMap(nil))
	assert.True(t, isFatalError(err))
}

func TestViewlessUnitRenameDDLReplayAmbiguousFatal(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("ambiguous rename replay is fatal before issuing command", func(mt *mtest.T) {
		ResetTimeseriesMetaCacheForTest()
		defer ResetTimeseriesMetaCacheForTest()
		conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://rename-mock"}
		gen := currentMetaGen()
		tsMetaStore.Lock()
		tsMetaStore.topo[targetTopoKey(conn)] = targetTopoInfo{FCVKnown: true, ViewlessMode: true}
		tsMetaStore.colls[targetCollKey(conn, "db", "old")] = collMetaEntry{
			gen: gen, info: collMetaInfo{Exists: false},
		}
		tsMetaStore.colls[targetCollKey(conn, "db", "new")] = collMetaEntry{
			gen: gen, info: collMetaInfo{Exists: true, Type: "timeseries"},
		}
		tsMetaStore.Unlock()
		pLog := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
			Operation: "c", Namespace: "db.$cmd", IsTimeseries: true,
			Object: bson.D{{Key: "renameCollection", Value: "db.old"}, {Key: "to", Value: "db.new"}},
		}}
		err := executeDDLLog(conn, "db", pLog, 0, 0)
		require.Error(mt, err)
		assert.True(mt, isFatalError(err))
		assert.Contains(mt, err.Error(), "cannot confirm")
		assert.Empty(mt, mt.GetAllStartedEvents(), "ambiguous rename must not issue a command")
	})
}

func TestViewlessUnitRenameDDLNamespaceAmbiguousFatal(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	cases := []struct {
		name       string
		code       int32
		message    string
		wantDetail string
	}{
		{
			name:       "stale cache rename returning NamespaceNotFound is fatal",
			code:       26,
			message:    "Source collection db.old does not exist",
			wantDetail: "NamespaceNotFound",
		},
		{
			name:       "unrelated destination returning NamespaceExists is fatal",
			code:       48,
			message:    "target namespace exists",
			wantDetail: "NamespaceExists",
		},
	}
	for _, tc := range cases {
		tc := tc
		mt.Run(tc.name, func(mt *mtest.T) {
			ResetTimeseriesMetaCacheForTest()
			defer ResetTimeseriesMetaCacheForTest()
			conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://rename-race-mock"}
			gen := currentMetaGen()
			tsMetaStore.Lock()
			tsMetaStore.topo[targetTopoKey(conn)] = targetTopoInfo{FCVKnown: true, ViewlessMode: true}
			tsMetaStore.colls[targetCollKey(conn, "db", "old")] = collMetaEntry{
				gen: gen, info: collMetaInfo{Exists: true, Type: "timeseries"},
			}
			tsMetaStore.colls[targetCollKey(conn, "db", "new")] = collMetaEntry{
				gen: gen, info: collMetaInfo{Exists: true, Type: "timeseries"},
			}
			tsMetaStore.Unlock()
			pLog := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
				Operation: "c", Namespace: "db.$cmd", IsTimeseries: true,
				Object: bson.D{{Key: "renameCollection", Value: "db.old"}, {Key: "to", Value: "db.new"}},
			}}
			mt.AddMockResponses(mtest.CreateCommandErrorResponse(mtest.CommandError{
				Code: tc.code, Message: tc.message,
			}))
			err := executeDDLLog(conn, "db", pLog, 0, 0)
			require.Error(mt, err)
			assert.True(mt, isFatalError(err))
			assert.Contains(mt, err.Error(), "cannot confirm")
			assert.Contains(mt, err.Error(), tc.wantDetail)
			assert.NotEmpty(mt, mt.GetAllStartedEvents(), "rename command should have been issued before the race error")
		})
	}
}

func TestViewlessUnitMemoSeparatesRequirementFlag(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	orders := []struct {
		name     string
		firstReq bool
	}{
		{name: "ordinary first", firstReq: false},
		{name: "protected first", firstReq: true},
	}
	writers := []struct {
		name string
		run  func(*mtest.T, *utils.MongoCommunityConn, []*OplogRecord) error
	}{
		{
			name: "bulk",
			run: func(mt *mtest.T, conn *utils.MongoCommunityConn, records []*OplogRecord) error {
				return (&BulkWriter{conn: conn}).doInsert("db", "ts", bson.E{}, records, false)
			},
		},
		{
			name: "single",
			run: func(mt *mtest.T, conn *utils.MongoCommunityConn, records []*OplogRecord) error {
				return (&SingleWriter{conn: conn}).doInsert("db", "ts", bson.E{}, records, false)
			},
		},
		{
			name: "command",
			run: func(mt *mtest.T, conn *utils.MongoCommunityConn, records []*OplogRecord) error {
				return (&CommandWriter{conn: conn}).doInsert("db", "ts", bson.E{}, records, false)
			},
		},
	}
	for _, w := range writers {
		for _, order := range orders {
			w, order := w, order
			mt.Run(w.name+"/"+order.name, func(mt *mtest.T) {
				ResetTimeseriesMetaCacheForTest()
				defer ResetTimeseriesMetaCacheForTest()
				conn := &utils.MongoCommunityConn{Client: mt.Client, URL: "mongodb://memo-requirement-mock"}
				tsMetaStore.Lock()
				tsMetaStore.topo[targetTopoKey(conn)] = targetTopoInfo{FCVKnown: true, ViewlessMode: false}
				tsMetaStore.Unlock()

				makeRec := func(protected bool, id int32) *OplogRecord {
					rec, _ := lazyRecord(mt, "i", bson.D{{Key: "_id", Value: id}})
					pl := rec.original.partialLog
					pl.Namespace = "db.ts"
					pl.IsTimeseries = false
					pl.RequiresViewlessTarget = protected
					return rec
				}
				first := makeRec(order.firstReq, 1)
				second := makeRec(!order.firstReq, 2)
				combiner := LogsGroupCombiner{maxGroupNr: 10, maxGroupSize: 1024 * 1024}
				groups := combiner.mergeToGroups([]*OplogRecord{first, second})
				require.Len(mt, groups, 1, "same namespace/op/gid must stay in one batch")
				// Allow the buggy path (where the requirement is lost in the
				// memo cache) to proceed far enough to execute a write.
				mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}),
					mtest.CreateSuccessResponse(bson.E{Key: "n", Value: int32(1)}))
				err := w.run(mt, conn, groups[0].oplogRecords)
				require.Error(mt, err)
				assert.True(mt, isFatalError(err),
					"legacy target must reject the protected record in the same batch: %T %v", err, err)
			})
		}
	}
}
