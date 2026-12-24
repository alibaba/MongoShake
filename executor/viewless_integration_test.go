//go:build integration
// +build integration

package executor

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
	"github.com/alibaba/MongoShake/v2/unit_test_common"
)

func itConnect(t *testing.T, url string) *utils.MongoCommunityConn {
	t.Helper()
	conn, err := utils.NewMongoCommunityConn(url, utils.VarMongoConnectModePrimary, true,
		utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, "")
	mustNoErr(t, err, "connect target")
	return conn
}

func itResetCache() {
	ResetTimeseriesMetaCacheForTest()
}

func itLatestOplogTs(t *testing.T, conn *utils.MongoCommunityConn) primitive.Timestamp {
	t.Helper()
	var out struct {
		Ts primitive.Timestamp `bson:"ts"`
	}
	err := conn.Client.Database("local").Collection("oplog.rs").
		FindOne(context.Background(), bson.D{}, options.FindOne().SetSort(bson.D{{Key: "$natural", Value: -1}})).
		Decode(&out)
	mustNoErr(t, err, "read latest oplog ts")
	return out.Ts
}

func itFindOplogs(t *testing.T, conn *utils.MongoCommunityConn, db string, after primitive.Timestamp) []*oplog.PartialLog {
	t.Helper()
	ctx := context.Background()
	cur, err := conn.Client.Database("local").Collection("oplog.rs").Find(ctx,
		bson.D{
			{Key: "ts", Value: bson.D{{Key: "$gt", Value: after}}},
			{Key: "ns", Value: bson.D{{Key: "$in", Value: bson.A{db + ".ts", db + ".$cmd"}}}},
		},
		options.Find().SetSort(bson.D{{Key: "$natural", Value: 1}}))
	mustNoErr(t, err, "find oplogs")
	defer cur.Close(ctx)
	var logs []*oplog.PartialLog
	for cur.Next(ctx) {
		var raw bson.Raw
		mustNoErr(t, cur.Decode(&raw))
		pl := &oplog.PartialLog{}
		mustNoErr(t, bson.Unmarshal(raw, &pl.ParsedLog))
		logs = append(logs, pl)
	}
	mustNoErr(t, cur.Err())
	return logs
}

func itRewriteNS(pl *oplog.PartialLog, newDB string) *oplog.PartialLog {
	cp := *pl
	parts := bson.E{}
	_ = parts
	if nsParts := strings.SplitN(pl.Namespace, ".", 2); len(nsParts) == 2 {
		cp.Namespace = newDB + "." + nsParts[1]
	}
	return &cp
}

func itCreateTS(t *testing.T, conn *utils.MongoCommunityConn, db, coll string) {
	t.Helper()
	err := conn.Client.Database(db).RunCommand(context.Background(), bson.D{
		{Key: "create", Value: coll},
		{Key: "timeseries", Value: bson.D{
			{Key: "timeField", Value: "t"},
			{Key: "metaField", Value: "m"},
		}},
	}).Err()
	mustNoErr(t, err, "create timeseries %s.%s", db, coll)
}

func itMakeRecord(pl *oplog.PartialLog) *OplogRecord {
	return &OplogRecord{
		original: &PartialLogWithCallback{partialLog: pl},
	}
}

func itRawFindAll(t *testing.T, conn *utils.MongoCommunityConn, db, coll string) []bson.D {
	t.Helper()
	res, err := conn.Client.Database(db).RunCommand(context.Background(), bson.D{
		{Key: "find", Value: coll},
		{Key: "filter", Value: bson.D{}},
		{Key: "rawData", Value: true},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: 1}}},
	}).DecodeBytes()
	mustNoErr(t, err, "rawData find %s.%s", db, coll)
	cur, ok := res.Lookup("cursor").DocumentOK()
	mustTrue(t, ok)
	batchVal, err := cur.LookupErr("firstBatch")
	mustNoErr(t, err)
	arr, ok := batchVal.ArrayOK()
	mustTrue(t, ok)
	vals, err := arr.Values()
	mustNoErr(t, err)
	out := make([]bson.D, 0, len(vals))
	for _, v := range vals {
		raw, ok := v.DocumentOK()
		mustTrue(t, ok)
		var d bson.D
		mustNoErr(t, bson.Unmarshal(raw, &d))
		out = append(out, d)
	}
	return out
}

func itReplayWithWriter(t *testing.T, conn *utils.MongoCommunityConn, writer BasicWriter,
	srcDB, dstDB string, metadata bson.E, logs []*oplog.PartialLog) {
	t.Helper()
	for _, pl := range logs {
		if pl.Operation == "c" {
			continue
		}
		target := itRewriteNS(pl, dstDB)
		rec := itMakeRecord(target)
		var err error
		switch target.Operation {
		case "i":
			err = writer.doInsert(dstDB, "ts", metadata, []*OplogRecord{rec}, true)
		case "u":
			err = writer.doUpdate(dstDB, "ts", metadata, []*OplogRecord{rec}, false)
		case "d":
			err = writer.doDelete(dstDB, "ts", metadata, []*OplogRecord{rec})
		}
		mustNoErr(t, err, "replay %s %s", target.Operation, target.Namespace)
	}
}

func TestViewlessIntegrationReplayCRUD(t *testing.T) {
	url := unit_test_common.RequireTestUrl90(t)
	conn := itConnect(t, url)
	defer conn.Close()
	itResetCache()

	srcDB := unit_test_common.UniqueTestDB("vit_crud_src")
	ctx := context.Background()
	defer conn.Client.Database(srcDB).Drop(ctx)

	// Create source timeseries and capture real viewless oplogs.
	itCreateTS(t, conn, srcDB, "ts")
	start := itLatestOplogTs(t, conn)

	src := conn.Client.Database(srcDB).Collection("ts")
	baseTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	// First insert creates the bucket document (op i).
	_, err := src.InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(1)}, {Key: "t", Value: baseTime},
		{Key: "m", Value: bson.D{{Key: "dev", Value: "a"}}}, {Key: "x", Value: int32(1)},
	})
	mustNoErr(t, err)
	// Second insert into the same bucket produces an `op:u` with $v:2 diff sdata.b.
	_, err = src.InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(2)}, {Key: "t", Value: baseTime.Add(time.Second)},
		{Key: "m", Value: bson.D{{Key: "dev", Value: "a"}}}, {Key: "x", Value: int32(2)},
	})
	mustNoErr(t, err)
	// Separate meta bucket, then delete it to cover viewless delete replay.
	_, err = src.InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(3)}, {Key: "t", Value: baseTime.Add(2 * time.Second)},
		{Key: "m", Value: bson.D{{Key: "dev", Value: "b"}}}, {Key: "x", Value: int32(3)},
	})
	mustNoErr(t, err)
	_, err = src.DeleteMany(ctx, bson.D{{Key: "m", Value: bson.D{{Key: "dev", Value: "b"}}}})
	mustNoErr(t, err)

	logs := itFindOplogs(t, conn, srcDB, start)
	var sawInsert, sawDiffUpdate bool
	for _, pl := range logs {
		if pl.Operation == "c" {
			continue
		}
		assert.True(t, pl.IsTimeseries, "viewless CRUD oplog should carry isTimeseries: op=%s ns=%s", pl.Operation, pl.Namespace)
		if pl.Operation == "i" {
			sawInsert = true
		}
		if pl.Operation == "u" {
			if diff, ok := oplog.GetKey(pl.Object, "diff").(bson.D); ok {
				if oplog.GetKey(diff, "sdata") != nil {
					sawDiffUpdate = true
				}
			}
		}
	}
	mustTrue(t, sawInsert, "expected viewless insert oplog")
	mustTrue(t, sawDiffUpdate, "expected viewless $v:2 diff with sdata")

	srcRaw := itRawFindAll(t, conn, srcDB, "ts")
	mustNotEmpty(t, srcRaw)

	// Replay with each writer to its own target timeseries collection.
	// CommandWriter is constructed directly: metadata {g: ...} selects it through
	// NewDbWriter, but public MongoDB rejects the internal cascade g field on
	// command writes.
	writers := []struct {
		name   string
		writer BasicWriter
	}{
		{name: "bulk", writer: NewDbWriter(conn, bson.E{}, true, 0)},
		{name: "single", writer: NewDbWriter(conn, bson.E{}, false, 0)},
		{name: "command", writer: &CommandWriter{conn: conn}},
	}
	for _, w := range writers {
		t.Run(w.name, func(t *testing.T) {
			dstDB := unit_test_common.UniqueTestDB("vit_crud_" + w.name)
			defer conn.Client.Database(dstDB).Drop(ctx)
			itCreateTS(t, conn, dstDB, "ts")
			itResetCache()
			itReplayWithWriter(t, conn, w.writer, srcDB, dstDB, bson.E{}, logs)
			dstRaw := itRawFindAll(t, conn, dstDB, "ts")
			assert.Len(t, dstRaw, len(srcRaw), "raw bucket count mismatch for writer %s", w.name)
			// Compare bucket docs by _id.
			srcMap := map[interface{}]bson.D{}
			for _, d := range srcRaw {
				srcMap[oplog.GetKey(d, "_id")] = d
			}
			for _, d := range dstRaw {
				id := oplog.GetKey(d, "_id")
				exp, ok := srcMap[id]
				mustTrue(t, ok, "unexpected target bucket %v", id)
				assert.True(t, dupDocEqual(d, exp), "bucket %v differs for writer %s", id, w.name)
			}
			// Normal logical query should return the two remaining measurements.
			cnt, err := conn.Client.Database(dstDB).Collection("ts").CountDocuments(ctx, bson.D{})
			mustNoErr(t, err)
			assert.EqualValues(t, 2, cnt)
		})
	}
}

func TestViewlessIntegrationTxnInnerNoFlagFallback(t *testing.T) {
	url := unit_test_common.RequireTestUrl90(t)
	conn := itConnect(t, url)
	defer conn.Close()
	itResetCache()

	srcDB := unit_test_common.UniqueTestDB("vit_txn_src")
	dstDB := unit_test_common.UniqueTestDB("vit_txn_dst")
	ctx := context.Background()
	defer conn.Client.Database(srcDB).Drop(ctx)
	defer conn.Client.Database(dstDB).Drop(ctx)
	itCreateTS(t, conn, srcDB, "ts")
	start := itLatestOplogTs(t, conn)
	src := conn.Client.Database(srcDB).Collection("ts")
	baseTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	_, err := src.InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(1)}, {Key: "t", Value: baseTime},
		{Key: "m", Value: bson.D{{Key: "dev", Value: "a"}}}, {Key: "x", Value: int32(1)},
	})
	mustNoErr(t, err)
	_, err = src.InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(2)}, {Key: "t", Value: baseTime.Add(time.Second)},
		{Key: "m", Value: bson.D{{Key: "dev", Value: "a"}}}, {Key: "x", Value: int32(2)},
	})
	mustNoErr(t, err)
	logs := itFindOplogs(t, conn, srcDB, start)
	var insertLog, updateLog *oplog.PartialLog
	for _, pl := range logs {
		if pl.Operation == "i" && insertLog == nil {
			insertLog = pl
		}
		if pl.Operation == "u" && oplog.GetKey(pl.Object, "diff") != nil {
			updateLog = pl
		}
	}
	mustNotNil(t, insertLog)
	mustNotNil(t, updateLog)

	itCreateTS(t, conn, dstDB, "ts")
	itResetCache()
	writer := NewDbWriter(conn, bson.E{}, true, 0)
	// Replay the insert first.
	ins := itRewriteNS(insertLog, dstDB)
	mustNoErr(t, writer.doInsert(dstDB, "ts", bson.E{}, []*OplogRecord{itMakeRecord(ins)}, true))
	// Strip isTimeseries to emulate transaction-inner viewless op without the flag.
	upd := itRewriteNS(updateLog, dstDB)
	upd.IsTimeseries = false
	mustNoErr(t, writer.doUpdate(dstDB, "ts", bson.E{}, []*OplogRecord{itMakeRecord(upd)}, false),
		"viewless update without isTimeseries should use target metadata fallback")

	dstRaw := itRawFindAll(t, conn, dstDB, "ts")
	mustLen(t, dstRaw, 1)
	assert.True(t, dupDocEqual(dstRaw[0], itRawFindAll(t, conn, srcDB, "ts")[0]),
		"fallback update result should match source bucket")
}

func TestViewlessIntegrationDuplicateInsert(t *testing.T) {
	url := unit_test_common.RequireTestUrl90(t)
	conn := itConnect(t, url)
	defer conn.Close()
	itResetCache()
	srcDB := unit_test_common.UniqueTestDB("vit_dup_src")
	dstDB := unit_test_common.UniqueTestDB("vit_dup_dst")
	ctx := context.Background()
	defer conn.Client.Database(srcDB).Drop(ctx)
	defer conn.Client.Database(dstDB).Drop(ctx)
	itCreateTS(t, conn, srcDB, "ts")
	start := itLatestOplogTs(t, conn)
	src := conn.Client.Database(srcDB).Collection("ts")
	_, err := src.InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(1)},
		{Key: "t", Value: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
		{Key: "m", Value: bson.D{{Key: "dev", Value: "a"}}}, {Key: "x", Value: int32(1)},
	})
	mustNoErr(t, err)
	logs := itFindOplogs(t, conn, srcDB, start)
	var insertLog *oplog.PartialLog
	for _, pl := range logs {
		if pl.Operation == "i" {
			insertLog = pl
			break
		}
	}
	mustNotNil(t, insertLog)
	itCreateTS(t, conn, dstDB, "ts")
	itResetCache()
	writer := NewDbWriter(conn, bson.E{}, true, 0)
	ins := itRewriteNS(insertLog, dstDB)
	mustNoErr(t, writer.doInsert(dstDB, "ts", bson.E{}, []*OplogRecord{itMakeRecord(ins)}, true))
	// Idempotent duplicate replay must not fail.
	mustNoErr(t, writer.doInsert(dstDB, "ts", bson.E{}, []*OplogRecord{itMakeRecord(itRewriteNS(insertLog, dstDB))}, true))
	dstRaw := itRawFindAll(t, conn, dstDB, "ts")
	assert.Len(t, dstRaw, 1)
}

func TestViewlessIntegrationDDLReplay(t *testing.T) {
	url := unit_test_common.RequireTestUrl90(t)
	conn := itConnect(t, url)
	defer conn.Close()
	itResetCache()
	srcDB := unit_test_common.UniqueTestDB("vit_ddl_src")
	dstDB := unit_test_common.UniqueTestDB("vit_ddl_dst")
	ctx := context.Background()
	defer conn.Client.Database(srcDB).Drop(ctx)
	defer conn.Client.Database(dstDB).Drop(ctx)
	start := itLatestOplogTs(t, conn)
	// Create viewless collection; kernel emits create + default flat createIndexes.
	mustNoErr(t, conn.Client.Database(srcDB).RunCommand(ctx, bson.D{
		{Key: "create", Value: "ts"},
		{Key: "timeseries", Value: bson.D{{Key: "timeField", Value: "t"}, {Key: "metaField", Value: "m"}}},
	}).Err())
	src := conn.Client.Database(srcDB).Collection("ts")
	_, err := src.InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(1)}, {Key: "t", Value: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
		{Key: "m", Value: bson.D{{Key: "dev", Value: "a"}}}, {Key: "x", Value: int32(1)},
	})
	mustNoErr(t, err)
	_, err = src.Indexes().CreateMany(ctx, []mongo.IndexModel{
		{Keys: bson.D{{Key: "m", Value: 1}}, Options: options.Index().SetName("m_1")},
		{Keys: bson.D{{Key: "x", Value: 1}}, Options: options.Index().SetName("x_1")},
	})
	mustNoErr(t, err)

	logs := itFindOplogs(t, conn, srcDB, start)
	var ddlLogs []*oplog.PartialLog
	for _, pl := range logs {
		if pl.Operation != "c" {
			continue
		}
		cmd, _ := oplog.ExtraCommandName(pl.Object)
		if cmd == "startIndexBuild" || cmd == "abortIndexBuild" {
			continue
		}
		ddlLogs = append(ddlLogs, itRewriteNS(pl, dstDB))
	}
	mustNotEmpty(t, ddlLogs)
	itResetCache()
	var sawCreate, sawCreateIndexes bool
	for _, ddl := range ddlLogs {
		cmd, _ := oplog.ExtraCommandName(ddl.Object)
		if cmd == "create" {
			sawCreate = true
		}
		if cmd == "createIndexes" {
			sawCreateIndexes = true
		}
		err := executeDDLLog(conn, dstDB, ddl, 0, 0)
		mustNoErr(t, err, "replay DDL %s %v", cmd, ddl.Object)
	}
	assert.True(t, sawCreate, "expected create DDL")
	assert.True(t, sawCreateIndexes, "expected default createIndexes DDL")

	assertTSIndexes := func(db string) map[string]string {
		cur, err := conn.Client.Database(db).Collection("ts").Indexes().List(ctx)
		mustNoErr(t, err)
		defer cur.Close(ctx)
		out := map[string]string{}
		for cur.Next(ctx) {
			var idx struct {
				Name string `bson:"name"`
				Key  bson.D `bson:"key"`
			}
			mustNoErr(t, cur.Decode(&idx))
			raw, _ := bson.Marshal(idx.Key)
			out[idx.Name] = string(raw)
		}
		return out
	}
	srcIdx := assertTSIndexes(srcDB)
	dstIdx := assertTSIndexes(dstDB)
	assert.Equal(t, srcIdx, dstIdx, "target indexes should match source logical indexes")
	assert.Contains(t, dstIdx, "m_1_t_1", "default viewless index should be replayed")
	assert.Contains(t, dstIdx, "x_1")
}

func TestViewlessIntegrationMongosFailLoud(t *testing.T) {
	url := unit_test_common.RequireTestUrl90Sharding(t)
	conn := itConnect(t, url)
	defer conn.Close()
	itResetCache()
	defer itResetCache()

	ctx := context.Background()
	db := unit_test_common.UniqueTestDB("vit_mongos")
	defer conn.Client.Database(db).Drop(ctx)
	err := conn.Client.Database(db).RunCommand(ctx, bson.D{
		{Key: "create", Value: "ts"},
		{Key: "timeseries", Value: bson.D{{Key: "timeField", Value: "t"}, {Key: "metaField", Value: "m"}}},
	}).Err()
	mustNoErr(t, err, "create timeseries on mongos target")
	// Classification on flagged/unmarked viewless ops must fail with a fatal error.
	pLog := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation:    "u",
		Namespace:    db + ".ts",
		IsTimeseries: true,
		Object:       bson.D{{Key: "$v", Value: int32(2)}, {Key: "diff", Value: bson.D{{Key: "smeta", Value: bson.D{{Key: "u", Value: bson.D{{Key: "dev", Value: "b"}}}}}}}},
		Query:        bson.D{{Key: "_id", Value: "x"}},
	}}
	_, clsErr := classifyWriterOp(conn, pLog, db, "ts")
	mustErr(t, clsErr, "viewless op on mongos target must fail loud (createErr=%v)", err)
	assert.True(t, isFatalError(clsErr), "expected fatal error on mongos target, got %T %v", clsErr, clsErr)

	// Transaction-inner viewless ops lack isTimeseries; mongos skips FCV
	// probing, so classification must fall back to listCollections metadata and
	// fail loud on an existing timeseries target instead of replaying as plain CRUD.
	if err == nil {
		unmarked := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "u", Namespace: db + ".ts"}}
		_, unmarkedErr := classifyWriterOp(conn, unmarked, db, "ts")
		mustErr(t, unmarkedErr, "unmarked timeseries op on mongos target must fail loud")
		assert.True(t, isFatalError(unmarkedErr), "expected fatal error on unscoped mongos timeseries op, got %T %v", unmarkedErr, unmarkedErr)
	}

	// Ordinary CRUD on mongos must not be blocked by FCV probing.
	ordinary := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Operation: "i", Namespace: db + ".regular"}}
	kind, ordErr := classifyWriterOp(conn, ordinary, db, "regular")
	mustNoErr(t, ordErr, "ordinary insert classification on mongos")
	assert.Equal(t, tsKindNormal, kind)
}

func TestViewlessIntegrationRawDataSmoke(t *testing.T) {
	// Sanity check that the 9.0 target actually behaves as viewless and rawData works.
	url := unit_test_common.RequireTestUrl90(t)
	conn := itConnect(t, url)
	defer conn.Close()
	ctx := context.Background()
	// Use unique db to avoid interfering with other tests.
	db := unit_test_common.UniqueTestDB("vit_probe")
	itCreateTS(t, conn, db, "ts")
	defer conn.Client.Database(db).Drop(ctx)
	var out bson.M
	err := conn.Client.Database(db).RunCommand(ctx, bson.D{
		{Key: "listCollections", Value: 1},
		{Key: "filter", Value: bson.D{{Key: "name", Value: "ts"}}},
	}).Decode(&out)
	mustNoErr(t, err)
	// Verify FCV parse through live connection (fetchTargetTopo).
	topo, err := fetchTargetTopo(conn)
	mustNoErr(t, err)
	assert.True(t, topo.ViewlessMode)
	assert.False(t, topo.IsMongos)
	_ = mongo.ErrNoDocuments
}

var _ = mongo.ErrNoDocuments

func mustNoErr(t *testing.T, err error, msgAndArgs ...interface{}) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v %v", err, msgAndArgs)
	}
}

func mustErr(t *testing.T, err error, msgAndArgs ...interface{}) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error, got nil %v", msgAndArgs)
	}
}

func mustTrue(t *testing.T, cond bool, msgAndArgs ...interface{}) {
	t.Helper()
	if !cond {
		t.Fatalf("condition false %v", msgAndArgs)
	}
}

func mustNotNil(t *testing.T, v interface{}, msgAndArgs ...interface{}) {
	t.Helper()
	if v == nil {
		t.Fatalf("unexpected nil %v", msgAndArgs)
	}
}

func mustNotEmpty(t *testing.T, v interface{}, msgAndArgs ...interface{}) {
	t.Helper()
	switch x := v.(type) {
	case []*oplog.PartialLog:
		if len(x) == 0 {
			t.Fatalf("unexpected empty %v", msgAndArgs)
		}
	case []bson.D:
		if len(x) == 0 {
			t.Fatalf("unexpected empty %v", msgAndArgs)
		}
	}
}

func mustLen(t *testing.T, v interface{}, n int, msgAndArgs ...interface{}) {
	t.Helper()
	switch x := v.(type) {
	case []bson.D:
		if len(x) != n {
			t.Fatalf("len=%d want %d %v", len(x), n, msgAndArgs)
		}
	case []*oplog.PartialLog:
		if len(x) != n {
			t.Fatalf("len=%d want %d %v", len(x), n, msgAndArgs)
		}
	default:
		t.Fatalf("unsupported len type %T", v)
	}
}

func TestViewlessIntegrationImplicitCreateThenUpdate(t *testing.T) {
	url := unit_test_common.RequireTestUrl90(t)
	conn := itConnect(t, url)
	defer conn.Close()
	itResetCache()
	ctx := context.Background()
	db := unit_test_common.UniqueTestDB("vit_implicit")
	defer conn.Client.Database(db).Drop(ctx)

	writer := NewDbWriter(conn, bson.E{}, true, 0)
	ins := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation: "i",
		Namespace: db + ".plain",
		Object:    bson.D{{Key: "_id", Value: int32(1)}, {Key: "x", Value: int32(1)}},
	}}
	mustNoErr(t, writer.doInsert(db, "plain", bson.E{}, []*OplogRecord{itMakeRecord(ins)}, true),
		"insert should implicitly create ordinary collection")
	upd := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation: "u",
		Namespace: db + ".plain",
		Object:    bson.D{{Key: "$set", Value: bson.D{{Key: "x", Value: int32(2)}}}},
		Query:     bson.D{{Key: "_id", Value: int32(1)}},
	}}
	mustNoErr(t, writer.doUpdate(db, "plain", bson.E{}, []*OplogRecord{itMakeRecord(upd)}, false),
		"update after implicit create must not be rejected by stale missing cache")
	var out struct {
		X int32 `bson:"x"`
	}
	mustNoErr(t, conn.Client.Database(db).Collection("plain").FindOne(ctx, bson.D{{Key: "_id", Value: int32(1)}}).Decode(&out))
	assert.Equal(t, int32(2), out.X)
}

func TestViewlessIntegrationRunCommandApplyOpsErrorPropagated(t *testing.T) {
	url := unit_test_common.RequireTestUrl90(t)
	conn := itConnect(t, url)
	defer conn.Close()
	ctx := context.Background()
	db := unit_test_common.UniqueTestDB("vit_applyops")
	defer conn.Client.Database(db).Drop(ctx)

	pLog := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation: "c",
		Namespace: db + ".$cmd",
		Object: bson.D{{Key: "applyOps", Value: bson.A{
			bson.D{
				{Key: "op", Value: "u"},
				{Key: "ns", Value: db + ".missing"},
				{Key: "o2", Value: bson.D{{Key: "_id", Value: int32(1)}}},
				{Key: "o", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "x", Value: int32(1)}}}}},
			},
		}}},
	}}
	err := RunCommand(db, "applyOps", pLog, conn.Client)
	mustErr(t, err, "failed applyOps DDL must return an error instead of nil")
}

func TestViewlessIntegrationMinimalPrivilegeMetadata(t *testing.T) {
	url := unit_test_common.RequireTestUrl90(t)
	conn := itConnect(t, url)
	defer conn.Close()
	ctx := context.Background()
	db := unit_test_common.UniqueTestDB("vit_minpriv")
	roleName := "limited_writer_role"
	userName := "limited_writer"
	password := itRandomPassword(t)
	var roleCreated, userCreated bool
	defer func() {
		if userCreated {
			_ = conn.Client.Database(db).RunCommand(ctx, bson.D{{Key: "dropUser", Value: userName}}).Err()
		}
		if roleCreated {
			_ = conn.Client.Database(db).RunCommand(ctx, bson.D{{Key: "dropRole", Value: roleName}}).Err()
		}
		_ = conn.Client.Database(db).Drop(ctx)
	}()

	_, err := conn.Client.Database(db).Collection("plain").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}})
	mustNoErr(t, err)
	mustNoErr(t, conn.Client.Database(db).RunCommand(ctx, bson.D{
		{Key: "create", Value: "ts"},
		{Key: "timeseries", Value: bson.D{{Key: "timeField", Value: "t"}, {Key: "metaField", Value: "m"}}},
	}).Err())

	mustNoErr(t, conn.Client.Database(db).RunCommand(ctx, bson.D{
		{Key: "createRole", Value: roleName},
		{Key: "privileges", Value: bson.A{bson.D{
			{Key: "resource", Value: bson.D{{Key: "db", Value: db}, {Key: "collection", Value: ""}}},
			{Key: "actions", Value: bson.A{"insert", "update", "remove"}},
		}}},
		{Key: "roles", Value: bson.A{}},
	}).Err())
	roleCreated = true
	mustNoErr(t, conn.Client.Database(db).RunCommand(ctx, bson.D{
		{Key: "createUser", Value: userName},
		{Key: "pwd", Value: password},
		{Key: "roles", Value: bson.A{bson.D{{Key: "role", Value: roleName}, {Key: "db", Value: db}}}},
	}).Err())
	userCreated = true

	limited, err := utils.NewMongoCommunityConn(itCredentialURL(url, userName, password, db),
		utils.VarMongoConnectModePrimary, true, utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, "")
	mustNoErr(t, err, "connect minimal privilege user")
	defer limited.Close()

	meta, err := fetchCollectionMeta(limited, db, "plain")
	mustNoErr(t, err, "limited user must list authorized plain collection")
	assert.True(t, meta.Exists)
	assert.Equal(t, "collection", meta.Type)

	meta, err = fetchCollectionMeta(limited, db, "ts")
	mustNoErr(t, err, "limited user must list authorized timeseries collection")
	assert.True(t, meta.Exists)
	assert.Equal(t, "timeseries", meta.Type)
}

func itRandomPassword(t *testing.T) string {
	t.Helper()
	buf := make([]byte, 18)
	_, err := rand.Read(buf)
	mustNoErr(t, err, "generate random test password")
	return base64.RawURLEncoding.EncodeToString(buf)
}

func TestViewlessIntegrationRawUpdateReplacementMatchedZero(t *testing.T) {
	url := unit_test_common.RequireTestUrl90(t)
	conn := itConnect(t, url)
	defer conn.Close()
	itResetCache()
	ctx := context.Background()
	db := unit_test_common.UniqueTestDB("vit_raw_update_zero")
	defer conn.Client.Database(db).Drop(ctx)
	itCreateTS(t, conn, db, "ts")

	_, err := conn.Client.Database(db).Collection("ts").InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(1)},
		{Key: "t", Value: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
		{Key: "m", Value: bson.D{{Key: "dev", Value: "a"}}},
		{Key: "x", Value: int32(1)},
	})
	mustNoErr(t, err)
	rawDocs := itRawFindAll(t, conn, db, "ts")
	mustNotEmpty(t, rawDocs)

	err = rawUpdateReplacement(conn, db, "ts",
		bson.D{{Key: "_id", Value: "missing-bucket"}}, rawDocs[0], false)
	mustErr(t, err, "replacement matching zero documents must fail")
	assert.True(t, isFatalError(err), "matched zero must be fatal, not retried or ignored")
	assert.Contains(t, err.Error(), "matched 0")
}

func TestViewlessIntegrationRawUpdateOnInsertDuplicatePropagates(t *testing.T) {
	url := unit_test_common.RequireTestUrl90(t)
	conn := itConnect(t, url)
	defer conn.Close()
	itResetCache()
	ctx := context.Background()
	db := unit_test_common.UniqueTestDB("vit_raw_ins_dup")
	defer conn.Client.Database(db).Drop(ctx)
	itCreateTS(t, conn, db, "ts")
	start := itLatestOplogTs(t, conn)

	_, err := conn.Client.Database(db).Collection("ts").InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(1)},
		{Key: "t", Value: time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
		{Key: "m", Value: bson.D{{Key: "dev", Value: "a"}}},
		{Key: "x", Value: int32(1)},
	})
	mustNoErr(t, err)
	rawDocs := itRawFindAll(t, conn, db, "ts")
	mustNotEmpty(t, rawDocs)
	var sourceTs primitive.Timestamp
	for _, pl := range itFindOplogs(t, conn, db, start) {
		if pl.Operation == "i" && pl.Namespace == db+".ts" {
			sourceTs = pl.Timestamp
			break
		}
	}
	mustTrue(t, sourceTs.T > 0, "source insert oplog timestamp must be non-zero")

	oldOptions := conf.Options
	defer func() { conf.Options = oldOptions }()
	conf.Options = conf.Configuration{
		IncrSyncExecutorDupKeyStrategy: utils.VarIncrSyncExecutorDupKeyStrategyError,
		IncrSyncConflictWriteTo:        NoDumpConflict,
	}

	// The replacement document carries the existing bucket _id while the upsert
	// filter misses, so the compensation write itself hits E11000. With the
	// strict duplicate strategy it must propagate instead of looking applied.
	pLog := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Operation:    "i",
		Namespace:    db + ".ts",
		Timestamp:    sourceTs,
		IsTimeseries: true,
		Object:       rawDocs[0],
		DocumentKey:  bson.D{{Key: "missing_key", Value: "no-match"}},
	}}
	writers := []struct {
		name   string
		writer BasicWriter
	}{
		{name: "single", writer: &SingleWriter{conn: conn}},
		{name: "command", writer: &CommandWriter{conn: conn}},
	}
	for _, tc := range writers {
		t.Run(tc.name, func(t *testing.T) {
			itResetCache()
			err := tc.writer.doUpdateOnInsert(db, "ts", bson.E{},
				[]*OplogRecord{itMakeRecord(pLog)}, true)
			mustErr(t, err, "replacement hitting E11000 must propagate for writer %s", tc.name)
			assert.True(t, utils.DuplicateKey(err),
				"expected duplicate-key error for writer %s, got %T %v", tc.name, err, err)
		})
	}
}
