package executor

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	"github.com/alibaba/MongoShake/v2/collector/transform"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
)

func TestViewlessUnitFCV(t *testing.T) {
	m, err := parseFCVMajor("9.0")
	assert.NoError(t, err)
	assert.Equal(t, 9, m)
	m, err = parseFCVMajor("8.3")
	assert.NoError(t, err)
	assert.Equal(t, 8, m)
	_, err = parseFCVMajor("")
	assert.Error(t, err)
	_, err = parseFCVMajor("abc")
	assert.Error(t, err)

	// Transitional FCV: version is old value on upgrade; targetVersion must be ignored.
	raw, err := bson.Marshal(bson.D{{Key: "featureCompatibilityVersion", Value: bson.D{
		{Key: "version", Value: "8.3"},
		{Key: "targetVersion", Value: "9.0"},
		{Key: "previousVersion", Value: "8.0"},
	}}})
	assert.NoError(t, err)
	m, err = parseFCVMajorFromResponse(raw)
	assert.NoError(t, err)
	assert.Equal(t, 8, m)

	raw, err = bson.Marshal(bson.D{{Key: "featureCompatibilityVersion", Value: bson.D{
		{Key: "version", Value: "9.0"},
		{Key: "previousVersion", Value: "8.3"},
	}}})
	assert.NoError(t, err)
	m, err = parseFCVMajorFromResponse(raw)
	assert.NoError(t, err)
	assert.Equal(t, 9, m)

	// MongoDB 3.4 returns featureCompatibilityVersion as a bare string.
	raw, err = bson.Marshal(bson.D{{Key: "featureCompatibilityVersion", Value: "3.4"}, {Key: "ok", Value: 1}})
	assert.NoError(t, err)
	m, err = parseFCVMajorFromResponse(raw)
	assert.NoError(t, err)
	assert.Equal(t, 3, m)

	raw, err = bson.Marshal(bson.D{{Key: "featureCompatibilityVersion", Value: "9.0"}, {Key: "ok", Value: 1}})
	assert.NoError(t, err)
	m, err = parseFCVMajorFromResponse(raw)
	assert.NoError(t, err)
	assert.Equal(t, 9, m)

	raw, err = bson.Marshal(bson.D{{Key: "featureCompatibilityVersion", Value: int32(9)}, {Key: "ok", Value: 1}})
	assert.NoError(t, err)
	_, err = parseFCVMajorFromResponse(raw)
	assert.Error(t, err)

	raw, err = bson.Marshal(bson.D{{Key: "ok", Value: 1}})
	assert.NoError(t, err)
	_, err = parseFCVMajorFromResponse(raw)
	assert.Error(t, err)

	// Handshake maxWireVersion parsing used for the pre-3.4 FCV guard.
	helloRaw, err := bson.Marshal(bson.D{{Key: "maxWireVersion", Value: int32(3)}})
	assert.NoError(t, err)
	assert.Equal(t, 3, parseHelloMaxWireVersion(helloRaw))
	helloRaw, err = bson.Marshal(bson.D{{Key: "ok", Value: 1}})
	assert.NoError(t, err)
	assert.Equal(t, 0, parseHelloMaxWireVersion(helloRaw))

	// Known-legacy targets (including pre-3.4 guards) must not probe metadata.
	lookupCalled := false
	kind, err := classifyTimeseriesOp(
		&oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.plain"}},
		"db", "plain", targetTopoInfo{FCVKnown: true, ViewlessMode: false},
		func(string, string) (collMetaInfo, error) {
			lookupCalled = true
			return collMetaInfo{}, nil
		})
	assert.NoError(t, err)
	assert.Equal(t, tsKindNormal, kind)
	assert.False(t, lookupCalled, "known legacy target must not issue per-op listCollections")

	// MongoDB 3.4 mongos (maxWireVersion=5, pre-5.0) is known legacy: ordinary CRUD
	// must not probe metadata and must not require listCollections privileges.
	var mongos34 targetTopoInfo
	applyMongosWireVersion(&mongos34, 5)
	assert.True(t, mongos34.IsMongos)
	assert.True(t, mongos34.FCVKnown)
	assert.False(t, mongos34.ViewlessMode)
	lookupCalled = false
	kind, err = classifyTimeseriesOp(
		&oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.plain"}},
		"db", "plain", mongos34, func(string, string) (collMetaInfo, error) {
			lookupCalled = true
			return collMetaInfo{}, nil
		})
	assert.NoError(t, err)
	assert.Equal(t, tsKindNormal, kind)
	assert.False(t, lookupCalled, "3.4 mongos known legacy must not probe metadata")

	// MongoDB 5.0-8.x mongos (maxWireVersion 13..28) supports time-series through
	// legacy views, so unmarked ops must keep metadata fallback and reject a
	// time-series target instead of replaying physical diffs as plain updates.
	for _, wire := range []int{13, 21, 25, 28} {
		var mongosOldTS targetTopoInfo
		applyMongosWireVersion(&mongosOldTS, wire)
		assert.True(t, mongosOldTS.IsMongos)
		assert.False(t, mongosOldTS.FCVKnown, "wire=%d", wire)
		assert.False(t, mongosOldTS.ViewlessMode)
		lookupCalled = false
		_, err = classifyTimeseriesOp(
			&oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.ts"}},
			"db", "ts", mongosOldTS, func(string, string) (collMetaInfo, error) {
				lookupCalled = true
				return collMetaInfo{Exists: true, Type: "timeseries"}, nil
			})
		assert.True(t, lookupCalled, "wire=%d must query metadata", wire)
		assert.True(t, isFatalError(err), "wire=%d timeseries target must fail loud", wire)
	}

	// MongoDB 9.0 mongos (maxWireVersion=29) remains unknown for metadata fallback.
	var mongos90 targetTopoInfo
	applyMongosWireVersion(&mongos90, 29)
	assert.True(t, mongos90.IsMongos)
	assert.False(t, mongos90.FCVKnown)
	assert.False(t, mongos90.ViewlessMode)

	// Cache generation invalidation clears stale collection metadata.
	ResetTimeseriesMetaCacheForTest()
	gen := currentMetaGen()
	key := tsCacheKey("db", "ts")
	tsMetaStore.Lock()
	tsMetaStore.colls[key] = collMetaEntry{gen: gen, info: collMetaInfo{Exists: true, Type: "timeseries"}}
	tsMetaStore.Unlock()
	bumpTimeseriesMetaGeneration()
	assert.NotEqual(t, gen, currentMetaGen())
	tsMetaStore.RLock()
	_, ok := tsMetaStore.colls[key]
	tsMetaStore.RUnlock()
	assert.False(t, ok)
}

func lookupFromMap(m map[string]collMetaInfo) metaLookupFunc {
	return func(db, coll string) (collMetaInfo, error) {
		if v, ok := m[db+"."+coll]; ok {
			return v, nil
		}
		return collMetaInfo{}, nil
	}
}

func TestTimeseriesClass(t *testing.T) {
	viewlessTopo := targetTopoInfo{ViewlessMode: true}
	legacyTopo := targetTopoInfo{ViewlessMode: false}

	tests := []struct {
		name       string
		pLog       *oplog.PartialLog
		db, coll   string
		topo       targetTopoInfo
		meta       map[string]collMetaInfo
		wantKind   tsKind
		wantFatal  bool
		wantAnyErr bool
	}{
		{
			name: "legacy buckets target legacy mode",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.system.buckets.ts"}},
			db:   "db", coll: "system.buckets.ts", topo: legacyTopo,
			wantKind: tsKindLegacy,
		},
		{
			name: "legacy buckets on viewless target fatal (cross FCV window)",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.system.buckets.ts"}},
			db:   "db", coll: "system.buckets.ts", topo: viewlessTopo,
			wantFatal: true,
		},
		{
			name: "flagged viewless op on legacy target fatal",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.ts", IsTimeseries: true}},
			db:   "db", coll: "ts", topo: legacyTopo,
			wantFatal: true,
		},
		{
			name: "normal collection on viewless target stays normal",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.normal"}},
			db:   "db", coll: "normal", topo: viewlessTopo,
			meta:     map[string]collMetaInfo{"db.normal": {Exists: true, Type: "collection"}},
			wantKind: tsKindNormal,
		},
		{
			name: "transaction inner viewless DML without flag uses target metadata",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.ts"}},
			db:   "db", coll: "ts", topo: viewlessTopo,
			meta:     map[string]collMetaInfo{"db.ts": {Exists: true, Type: "timeseries"}},
			wantKind: tsKindViewless,
		},
		{
			name: "flagged DML target collection fatal",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.ts", IsTimeseries: true}},
			db:   "db", coll: "ts", topo: viewlessTopo,
			meta:      map[string]collMetaInfo{"db.ts": {Exists: true, Type: "collection"}},
			wantFatal: true,
		},
		{
			name: "unflagged DML target view fatal",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.v"}},
			db:   "db", coll: "v", topo: viewlessTopo,
			meta:      map[string]collMetaInfo{"db.v": {Exists: true, Type: "view"}},
			wantFatal: true,
		},
		{
			name: "unflagged update missing target stays normal",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.missing"}},
			db:   "db", coll: "missing", topo: viewlessTopo,
			wantKind: tsKindNormal,
		},
		{
			name: "unflagged delete missing target stays no-op",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "d", Namespace: "db.missing"}},
			db:   "db", coll: "missing", topo: viewlessTopo,
			wantKind: tsKindNormal,
		},
		{
			name: "ambiguous viewless rename replay fatal",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "c", Namespace: "db.$cmd", IsTimeseries: true,
				Object: bson.D{{Key: "renameCollection", Value: "db.old"}, {Key: "to", Value: "db.new"}}}},
			db: "admin", coll: "$cmd", topo: viewlessTopo,
			meta:      map[string]collMetaInfo{"db.new": {Exists: true, Type: "timeseries"}},
			wantFatal: true,
		},
		{
			name: "unflagged insert missing target keeps legacy auto-create",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "i", Namespace: "db.missing"}},
			db:   "db", coll: "missing", topo: viewlessTopo,
			wantKind: tsKindNormal,
		},
		{
			name: "viewless target on mongos fatal",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.ts", IsTimeseries: true}},
			db:   "db", coll: "ts", topo: targetTopoInfo{ViewlessMode: true, IsMongos: true},
			meta:      map[string]collMetaInfo{"db.ts": {Exists: true, Type: "timeseries"}},
			wantFatal: true,
		},
		{
			name: "upgradeDowngrade command fatal",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "c", Namespace: "db.$cmd",
				Object: bson.D{{Key: "upgradeDowngradeViewlessTimeseries", Value: "ts"}, {Key: "isUpgrade", Value: false}}}},
			db: "db", coll: "$cmd", topo: viewlessTopo,
			wantFatal: true,
		},
		{
			name: "viewless create missing target allowed",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "c", Namespace: "db.$cmd", IsTimeseries: true,
				Object: bson.D{{Key: "create", Value: "ts"}}}},
			db: "db", coll: "$cmd", topo: viewlessTopo,
			wantKind: tsKindViewless,
		},
		{
			name: "viewless createIndexes on existing viewless target",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "c", Namespace: "db.$cmd", IsTimeseries: true,
				Object: bson.D{{Key: "createIndexes", Value: "ts"}, {Key: "key", Value: bson.D{{Key: "meta", Value: 1}}}, {Key: "name", Value: "m_1"}}}},
			db: "db", coll: "$cmd", topo: viewlessTopo,
			meta:     map[string]collMetaInfo{"db.ts": {Exists: true, Type: "timeseries"}},
			wantKind: tsKindViewless,
		},
		{
			name: "createIndexes missing target fatal",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "c", Namespace: "db.$cmd",
				Object: bson.D{{Key: "createIndexes", Value: "missing"}, {Key: "key", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "name", Value: "a_1"}}}},
			db: "db", coll: "$cmd", topo: viewlessTopo,
			wantFatal: true,
		},
		{
			name: "viewless DDL on target view fatal",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "c", Namespace: "db.$cmd", IsTimeseries: true,
				Object: bson.D{{Key: "drop", Value: "ts"}}}},
			db: "db", coll: "$cmd", topo: viewlessTopo,
			meta:      map[string]collMetaInfo{"db.ts": {Exists: true, Type: "view"}},
			wantFatal: true,
		},
		{
			name: "viewless drop missing target idempotent allowed",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "c", Namespace: "db.$cmd", IsTimeseries: true,
				Object: bson.D{{Key: "drop", Value: "ts"}}}},
			db: "db", coll: "$cmd", topo: viewlessTopo,
			wantKind: tsKindViewless,
		},
		{
			name: "viewless rename target view fatal",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "c", Namespace: "db.$cmd", IsTimeseries: true,
				Object: bson.D{{Key: "renameCollection", Value: "db.old"}, {Key: "to", Value: "db.new"}}}},
			db: "admin", coll: "$cmd", topo: viewlessTopo,
			meta: map[string]collMetaInfo{
				"db.old": {Exists: true, Type: "timeseries"},
				"db.new": {Exists: true, Type: "view"},
			},
			wantFatal: true,
		},
		{
			name: "viewless rename valid targets",
			pLog: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "c", Namespace: "db.$cmd", IsTimeseries: true,
				Object: bson.D{{Key: "renameCollection", Value: "db.old"}, {Key: "to", Value: "db.new"}}}},
			db: "admin", coll: "$cmd", topo: viewlessTopo,
			meta:     map[string]collMetaInfo{"db.old": {Exists: true, Type: "timeseries"}},
			wantKind: tsKindViewless,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			kind, err := classifyTimeseriesOp(tc.pLog, tc.db, tc.coll, tc.topo, lookupFromMap(tc.meta))
			if tc.wantAnyErr || tc.wantFatal {
				assert.Error(t, err, tc.name)
				if tc.wantFatal {
					assert.True(t, isFatalError(err), "expected fatal error, got %T %v", err, err)
				}
				return
			}
			assert.NoError(t, err, tc.name)
			assert.Equal(t, tc.wantKind, kind, tc.name)
		})
	}
}

func TestRawCommand(t *testing.T) {
	ins := buildRawInsertCommand("ts", []bson.D{bson.D{{Key: "_id", Value: 1}}}, false)
	assert.Equal(t, "ts", ins[0].Value)
	assert.Equal(t, false, oplog.GetKey(ins, "ordered"))
	assert.Equal(t, true, oplog.GetKey(ins, "rawData"))
	assert.Nil(t, oplog.GetKey(ins, "bypassDocumentValidation"))

	del := buildRawDeleteCommand("ts", []bson.D{bson.D{{Key: "_id", Value: 1}}}, false)
	assert.Equal(t, true, oplog.GetKey(del, "rawData"))
	des := oplog.GetKey(del, "deletes").(bson.A)
	assert.Len(t, des, 1)
	assert.Equal(t, true, oplog.GetKey(des[0].(bson.D), "limit") == int32(1))
	_ = des

	find := buildRawFindCommand("ts", bson.D{{Key: "_id", Value: 1}})
	assert.Equal(t, true, oplog.GetKey(find, "rawData"))
	assert.Equal(t, int32(1), oplog.GetKey(find, "limit"))
	assert.Equal(t, true, oplog.GetKey(find, "singleBatch"))

	upd := buildRawUpdateCommand("ts", bson.D{{Key: "_id", Value: 1}}, bson.D{{Key: "x", Value: 2}}, true)
	assert.Equal(t, true, oplog.GetKey(upd, "rawData"))
	ups := oplog.GetKey(upd, "updates").(bson.A)
	assert.Equal(t, true, oplog.GetKey(ups[0].(bson.D), "upsert"))

	ci := buildRawCreateIndexesCommand("ts", []bson.D{
		bson.D{{Key: "key", Value: bson.D{{Key: "meta", Value: 1}}}},
		bson.D{{Key: "name", Value: "m_1"}},
	})
	assert.Equal(t, true, oplog.GetKey(ci, "rawData"))
	assert.Equal(t, "ts", oplog.GetKey(ci, "createIndexes"))

	// Flat createIndexes physical spec extraction
	flat := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "c", Namespace: "db.$cmd", IsTimeseries: true,
		Object: bson.D{
			{Key: "createIndexes", Value: "ts"},
			{Key: "v", Value: int32(2)},
			{Key: "key", Value: bson.D{{Key: "meta", Value: 1}}},
			{Key: "name", Value: "m_1_t_1"},
			{Key: "originalSpec", Value: bson.D{{Key: "key", Value: bson.D{{Key: "m", Value: 1}}}}},
		}}}
	coll, cmd, err := viewlessCreateIndexesCommand(flat, "db")
	assert.NoError(t, err)
	assert.Equal(t, "ts", coll)
	assert.Equal(t, true, oplog.GetKey(cmd, "rawData"))
	indexes := oplog.GetKey(cmd, "indexes").(bson.A)
	assert.Len(t, indexes, 1)
	spec := indexes[0].(bson.D)
	assert.NotNil(t, oplog.GetKey(spec, "originalSpec"))
	assert.Equal(t, "m_1_t_1", oplog.GetKey(spec, "name"))

	cib := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "c", Namespace: "db.$cmd", IsTimeseries: true,
		Object: bson.D{
			{Key: "commitIndexBuild", Value: "ts"},
			{Key: "indexes", Value: bson.A{bson.D{{Key: "key", Value: bson.D{{Key: "meta", Value: 1}}}, {Key: "name", Value: "m_1_t_1"}}}},
		}}}
	coll, cmd, err = viewlessCreateIndexesCommand(cib, "db")
	assert.NoError(t, err)
	assert.Equal(t, "ts", coll)
	indexes = oplog.GetKey(cmd, "indexes").(bson.A)
	assert.Len(t, indexes, 1)
	assert.Equal(t, "m_1_t_1", oplog.GetKey(indexes[0].(bson.D), "name"))
}

func TestWriteConcern(t *testing.T) {
	oldInc := conf.Options.IncrSyncExecutorMajorityEnable
	oldFull := conf.Options.FullSyncExecutorMajorityEnable
	oldWt := utils.WriteConcernWTimeoutMs
	defer func() {
		conf.Options.IncrSyncExecutorMajorityEnable = oldInc
		conf.Options.FullSyncExecutorMajorityEnable = oldFull
		utils.WriteConcernWTimeoutMs = oldWt
	}()

	conf.Options.IncrSyncExecutorMajorityEnable = true
	conf.Options.FullSyncExecutorMajorityEnable = false
	utils.WriteConcernWTimeoutMs = 30000
	cmd := withWriteConcern(bson.D{{Key: "insert", Value: "ts"}})
	wc := oplog.GetKey(cmd, "writeConcern")
	assert.NotNil(t, wc)
	wcD := wc.(bson.D)
	assert.Equal(t, "majority", oplog.GetKey(wcD, "w"))
	assert.Equal(t, 30000, oplog.GetKey(wcD, "wtimeout"))

	utils.WriteConcernWTimeoutMs = 0
	wc = oplog.GetKey(withWriteConcern(bson.D{{Key: "x", Value: 1}}), "writeConcern")
	assert.Nil(t, oplog.GetKey(wc.(bson.D), "wtimeout"))

	conf.Options.IncrSyncExecutorMajorityEnable = false
	conf.Options.FullSyncExecutorMajorityEnable = false
	cmd = withWriteConcern(bson.D{{Key: "x", Value: 1}})
	assert.Nil(t, oplog.GetKey(cmd, "writeConcern"))
}

func TestApplyOpsDocViewless(t *testing.T) {
	pLog := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation:    "u",
		Namespace:    "db.ts",
		Object:       bson.D{{Key: "$v", Value: int32(2)}, {Key: "diff", Value: bson.D{{Key: "u", Value: bson.D{{Key: "a", Value: 1}}}}}},
		Query:        bson.D{{Key: "_id", Value: 1}},
		Upsert:       true,
		IsTimeseries: true,
		UI:           &primitive.Binary{Subtype: 4, Data: []byte{1}},
	}}
	doc := applyOpsDoc(pLog)
	assert.Equal(t, "u", oplog.GetKey(doc, "op"))
	assert.Equal(t, "db.ts", oplog.GetKey(doc, "ns"))
	assert.Equal(t, true, oplog.GetKey(doc, "b"))
	assert.Equal(t, true, oplog.GetKey(doc, "isTimeseries"))
	assert.NotNil(t, oplog.GetKey(doc, "o2"))
	assert.Nil(t, oplog.GetKey(doc, "ui"))
	assert.NoError(t, checkApplyOpsSize(pLog))

	legacy := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation: "u", Namespace: "db.system.buckets.ts",
		Object: bson.D{{Key: "$v", Value: int32(2)}},
	}}
	doc = applyOpsDoc(legacy)
	assert.Nil(t, oplog.GetKey(doc, "isTimeseries"))
	assert.Nil(t, oplog.GetKey(doc, "b"))

	// size guard
	huge := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation: "u", Namespace: "db.ts",
		Object: bson.D{{Key: "x", Value: string(make([]byte, maxApplyOpsInnerSize))}},
	}}
	err := checkApplyOpsSize(huge)
	assert.Error(t, err)
	assert.True(t, isFatalError(err))
}

func TestViewlessUnitTransform(t *testing.T) {
	nsTrans := transform.NewNamespaceTransform([]string{"fdb.ts:tdb.ts2"})
	innerOp := bson.D{
		{Key: "op", Value: "u"},
		{Key: "ns", Value: "fdb.ts"},
		{Key: "o", Value: bson.D{{Key: "$v", Value: int32(2)}, {Key: "diff", Value: bson.D{{Key: "sdata", Value: bson.D{{Key: "b", Value: bson.D{{Key: "x", Value: bson.D{{Key: "o", Value: int32(1)}, {Key: "d", Value: primitive.Binary{Data: []byte{1}}}}}}}}}}}}},
		{Key: "o2", Value: bson.D{{Key: "_id", Value: "bucket1"}}},
		{Key: "ui", Value: primitive.Binary{Subtype: 4, Data: []byte{1, 2, 3, 4}}},
		{Key: "isTimeseries", Value: true},
		{Key: "b", Value: true},
	}
	pLog := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Timestamp: primitive.Timestamp{T: 1, I: 1},
		Operation: "c",
		Namespace: "admin.$cmd",
		Object: bson.D{
			{Key: "applyOps", Value: bson.A{innerOp}},
		},
	}}
	out, err := transformPartialLog(pLog, nsTrans, false)
	assert.NoError(t, err)
	assert.NotNil(t, out)
	ops, err := oplog.NormalizeApplyOps(out.Object)
	assert.NoError(t, err)
	assert.Len(t, ops, 1)
	assert.Equal(t, "tdb.ts2", oplog.GetKey(ops[0], "ns"))
	assert.Equal(t, true, oplog.GetKey(ops[0], "isTimeseries"))
	assert.Equal(t, true, oplog.GetKey(ops[0], "b"))
	assert.NotNil(t, oplog.GetKey(ops[0], "o2"))
	assert.NotNil(t, oplog.GetKey(ops[0], "ui"))
	assert.Equal(t, "bucket1", oplog.GetKey(oplog.GetKey(ops[0], "o2").(bson.D), "_id"))
}

func TestFatalPrecedence(t *testing.T) {
	fe := fatalReplayf("unsupported topology")
	assert.True(t, isFatalError(fe))
	assert.False(t, IgnoreError(fe, "d", false))
	assert.False(t, IgnoreError(fe, "c", true))
	assert.False(t, IgnoreError(fe, "u", true))
	// Not a mongo.ServerError, so legacy ignore helpers cannot swallow it.
	_, ok := fe.(interface{ HasErrorCode(int) bool })
	assert.False(t, ok)
}

func TestViewlessUnitReviewFixes(t *testing.T) {
	viewlessTopo := targetTopoInfo{ViewlessMode: true, FCVKnown: true}
	legacyTopo := targetTopoInfo{ViewlessMode: false, FCVKnown: true}
	mongosTopo := targetTopoInfo{IsMongos: true, FCVKnown: false}
	unknownFCVTopo := targetTopoInfo{ViewlessMode: false, FCVKnown: false, FCVErr: "Unauthorized"}

	// Ordinary CRUD on mongos / FCV-unavailable targets stays normal for plain
	// targets (fail-loud is deferred to paths that need viewless determination).
	pLog := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "i", Namespace: "db.normal"}}
	kind, err := classifyTimeseriesOp(pLog, "db", "normal", mongosTopo, lookupFromMap(nil))
	assert.NoError(t, err)
	assert.Equal(t, tsKindNormal, kind)
	kind, err = classifyTimeseriesOp(pLog, "db", "normal", unknownFCVTopo, lookupFromMap(nil))
	assert.NoError(t, err)
	assert.Equal(t, tsKindNormal, kind)

	// Flagged viewless op on mongos / FCV-unavailable target fails loud.
	flagged := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.ts", IsTimeseries: true}}
	_, err = classifyTimeseriesOp(flagged, "db", "ts", mongosTopo, lookupFromMap(nil))
	assert.True(t, isFatalError(err))
	_, err = classifyTimeseriesOp(flagged, "db", "ts", unknownFCVTopo, lookupFromMap(nil))
	assert.True(t, isFatalError(err))

	// FCV unavailable + un-flagged DML on an existing timeseries target fails
	// loud; plain/ordinary collection targets stay normal.
	unflaggedDML := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.ts"}}
	for _, topo := range []targetTopoInfo{unknownFCVTopo, mongosTopo} {
		_, err = classifyTimeseriesOp(unflaggedDML, "db", "ts", topo,
			lookupFromMap(map[string]collMetaInfo{"db.ts": {Exists: true, Type: "timeseries"}}))
		assert.True(t, isFatalError(err), "topo=%+v", topo)
		kind, err = classifyTimeseriesOp(unflaggedDML, "db", "ts", topo,
			lookupFromMap(map[string]collMetaInfo{"db.ts": {Exists: true, Type: "collection"}}))
		assert.NoError(t, err)
		assert.Equal(t, tsKindNormal, kind)
		kind, err = classifyTimeseriesOp(unflaggedDML, "db", "plain", topo, lookupFromMap(nil))
		assert.NoError(t, err)
		assert.Equal(t, tsKindNormal, kind)
	}

	// Ordinary create view with viewOn keeps NamespaceExists idempotency on view target.
	createView := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation: "c", Namespace: "db.$cmd",
		Object: bson.D{{Key: "create", Value: "v"}, {Key: "viewOn", Value: "base"}},
	}}
	kind, err = classifyTimeseriesOp(createView, "db", "$cmd", viewlessTopo,
		lookupFromMap(map[string]collMetaInfo{"db.v": {Exists: true, Type: "view"}}))
	assert.NoError(t, err)
	assert.Equal(t, tsKindNormal, kind)

	// Legacy target topo still routes legacy buckets prefix.
	legacyLog := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: "db.system.buckets.ts"}}
	kind, err = classifyTimeseriesOp(legacyLog, "db", "system.buckets.ts", legacyTopo, lookupFromMap(nil))
	assert.NoError(t, err)
	assert.Equal(t, tsKindLegacy, kind)

	// Deterministic write errors become fatal; write-concern and transient errors do not.
	authErr := mongo.CommandError{Code: 13, Message: "not authorized"}
	assert.True(t, isFatalError(classifyTargetError(authErr)))
	invalidOpt := mongo.CommandError{Code: 72, Message: "InvalidOptions"}
	assert.True(t, isFatalError(classifyTargetError(invalidOpt)))
	transient := errors.New("network timeout")
	assert.False(t, isFatalError(classifyTargetError(transient)))
	wcExc := mongo.WriteException{WriteConcernError: &mongo.WriteConcernError{Code: 64, Message: "waiting for replication timed out"}}
	assert.True(t, isWriteConcernError(wcExc))
	assert.False(t, isFatalError(classifyTargetError(wcExc)))
}

func TestViewlessUnitClassifyCommandWriteErrors(t *testing.T) {
	mixed := mongo.WriteException{WriteErrors: []mongo.WriteError{
		{Index: 0, Code: 11000, Message: "duplicate key"},
		{Index: 1, Code: 121, Message: "document failed validation"},
	}}
	dups, realErr := classifyCommandWriteErrors(mixed)
	assert.Equal(t, []int{0}, dups)
	assert.Error(t, realErr, "mixed duplicate+validation must not be acknowledged")

	onlyDup := mongo.WriteException{WriteErrors: []mongo.WriteError{
		{Index: 1, Code: 11000, Message: "duplicate key"},
	}}
	dups, realErr = classifyCommandWriteErrors(onlyDup)
	assert.Equal(t, []int{1}, dups)
	assert.NoError(t, realErr)

	wcOnly := mongo.WriteException{WriteConcernError: &mongo.WriteConcernError{Code: 100, Message: "wc timeout"}}
	_, realErr = classifyCommandWriteErrors(wcOnly)
	assert.Error(t, realErr, "write concern error must not be treated as duplicate")

	records := []*OplogRecord{{}, {}, {}}
	assert.Len(t, selectOplogRecords(records, []int{2}), 1)
	assert.Len(t, selectOplogRecords(records, nil), 3)
}

func TestViewlessUnitSplitRawInsertBatches(t *testing.T) {
	var docs []bson.D
	for i := 0; i < 12; i++ {
		docs = append(docs, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "pad", Value: string(make([]byte, 400))},
		})
	}
	const budget = 1500
	batches := splitRawInsertBatches("ts", docs, false, budget)
	assert.Greater(t, len(batches), 1, "docs must be split by byte budget")
	next := 0
	for _, b := range batches {
		assert.Equal(t, next, b.start)
		next += len(b.docs)
		raw, err := bson.Marshal(withWriteConcern(buildRawInsertCommand("ts", b.docs, false)))
		assert.NoError(t, err)
		if len(b.docs) > 1 {
			assert.LessOrEqual(t, len(raw), budget, "multi-doc command must stay under budget")
		}
	}
	assert.Equal(t, len(docs), next, "all docs must be covered in order")

	single := splitRawInsertBatches("ts", docs[:1], false, 10)
	assert.Len(t, single, 1, "oversized single doc still produces one batch")
}

func TestViewlessUnitRunRawInsertBatches(t *testing.T) {
	var docs []bson.D
	for i := 0; i < 12; i++ {
		docs = append(docs, bson.D{
			{Key: "_id", Value: int32(i)},
			{Key: "pad", Value: string(make([]byte, 400))},
		})
	}
	const budget = 1500
	batches := splitRawInsertBatches("ts", docs, false, budget)
	assert.Greater(t, len(batches), 1)

	// Write-concern failure must stop immediately and not be masked by a later
	// batch network error.
	wc := &mongo.WriteConcernError{Code: 100, Message: "wc timeout"}
	calls := 0
	err := runRawInsertBatches("ts", docs, false, budget, func(b rawInsertBatch) error {
		calls++
		if calls == 1 {
			return mongo.WriteException{
				WriteErrors:       mongo.WriteErrors{{Index: 0, Code: 11000, Message: "dup"}},
				WriteConcernError: wc,
			}
		}
		return errors.New("network failure")
	})
	assert.Equal(t, 1, calls, "write-concern failure must stop remaining batches")
	var out mongo.WriteException
	assert.True(t, errors.As(err, &out))
	assert.Equal(t, wc, out.WriteConcernError)
	assert.True(t, isWriteConcernError(err))

	// Unordered duplicate errors across batches keep original indices.
	calls = 0
	err = runRawInsertBatches("ts", docs, false, budget, func(b rawInsertBatch) error {
		calls++
		return mongo.WriteException{WriteErrors: mongo.WriteErrors{{Index: 0, Code: 11000, Message: "dup"}}}
	})
	assert.Equal(t, len(batches), calls)
	dupIdx, realErr := utils.ClassifyBulkWriteErrors(err)
	assert.NoError(t, realErr)
	assert.Equal(t, []int{batches[0].start, batches[1].start}, dupIdx[:2])
}
