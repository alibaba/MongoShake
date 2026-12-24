package oplog

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

func TestViewlessUnitCodec(t *testing.T) {
	ui := primitive.Binary{Subtype: 4, Data: []byte{1, 2, 3, 4}}
	raw, err := bson.Marshal(bson.D{
		{Key: "ts", Value: primitive.Timestamp{T: 1700000000, I: 1}},
		{Key: "v", Value: 2},
		{Key: "op", Value: "u"},
		{Key: "ns", Value: "db.ts"},
		{Key: "ui", Value: ui},
		{Key: "o", Value: bson.D{{Key: "$v", Value: int32(2)}, {Key: "diff", Value: bson.D{{Key: "sdata", Value: bson.D{{Key: "b", Value: bson.D{{Key: "x", Value: bson.D{{Key: "o", Value: int32(1)}, {Key: "d", Value: primitive.Binary{Data: []byte{1}}}}}}}}}}}}},
		{Key: "o2", Value: bson.D{{Key: "_id", Value: "bucket1"}}},
		{Key: "isTimeseries", Value: true},
		{Key: "b", Value: true},
	})
	assert.NoError(t, err)

	var pl ParsedLog
	assert.NoError(t, bson.Unmarshal(raw, &pl))
	assert.True(t, pl.IsTimeseries)
	assert.True(t, pl.Upsert)
	assert.NotNil(t, pl.UI)
	assert.Equal(t, []byte{1, 2, 3, 4}, pl.UI.Data)
	assert.Equal(t, "bucket1", GetKey(pl.Query, "_id"))
	// ParseRaw must keep the metadata field and borrow the payloads.
	parsed, err := ParseRaw(raw)
	assert.NoError(t, err)
	assert.True(t, parsed.IsTimeseries)
	assert.True(t, parsed.Upsert)

	// NewPartialLog must tolerate bson.M o2 / value ui / nested maps produced by
	// ConvertBsonD2MExcept (see transformPartialLog applyOps path).
	m := bson.M{
		"op":           "u",
		"ns":           "db.ts",
		"o":            bson.D{{Key: "$v", Value: int32(2)}},
		"o2":           bson.M{"_id": "bucket1", "nested": bson.M{"k": int32(1)}},
		"ui":           ui,
		"isTimeseries": true,
		"b":            true,
	}
	fromMap := NewPartialLog(m)
	assert.Equal(t, "bucket1", GetKey(fromMap.Query, "_id"))
	assert.NotNil(t, fromMap.UI)
	assert.Equal(t, ui.Data, fromMap.UI.Data)
	assert.True(t, fromMap.IsTimeseries)
	assert.True(t, fromMap.Upsert)

	// Round-trip through Dump(keys,false) must preserve original keys.
	keys := map[string]struct{}{"op": {}, "ns": {}, "o": {}, "o2": {}, "ui": {}, "isTimeseries": {}, "b": {}}
	dumped := fromMap.Dump(keys, false)
	rawOut, err := bson.Marshal(dumped)
	assert.NoError(t, err)
	var back ParsedLog
	assert.NoError(t, bson.Unmarshal(rawOut, &back))
	assert.Equal(t, "db.ts", back.Namespace)
	assert.Equal(t, "bucket1", GetKey(back.Query, "_id"))
	assert.True(t, back.IsTimeseries)
	assert.True(t, back.Upsert)
	assert.NotNil(t, back.UI)

	// GatherApplyOps must keep isTimeseries in inner ops.
	inner := &PartialLog{ParsedLog: ParsedLog{
		Timestamp:    primitive.Timestamp{T: 100, I: 5},
		Operation:    "u",
		Namespace:    "db.ts",
		Object:       bson.D{{Key: "$v", Value: int32(2)}},
		Query:        bson.D{{Key: "_id", Value: "bucket1"}},
		IsTimeseries: true,
		Upsert:       true,
	}}
	agg, err := GatherApplyOps([]*PartialLog{inner})
	assert.NoError(t, err)
	assert.NotNil(t, agg)
	ops, err := NormalizeApplyOps(agg.Parsed.Object)
	assert.NoError(t, err)
	assert.Len(t, ops, 1)
	assert.Equal(t, true, GetKey(ops[0], "isTimeseries"))
	assert.Equal(t, true, GetKey(ops[0], "b"))
	assert.NotNil(t, GetKey(ops[0], "o2"))

	// ExtractInnerOps (transaction/non-txn applyOps unpack) preserves isTimeseries,
	// o2 and ui.
	txnRaw, err := bson.Marshal(bson.D{
		{Key: "ts", Value: primitive.Timestamp{T: 200, I: 3}},
		{Key: "t", Value: int64(1)},
		{Key: "v", Value: 2},
		{Key: "op", Value: "c"},
		{Key: "ns", Value: "admin.$cmd"},
		{Key: "o", Value: bson.D{{Key: "applyOps", Value: bson.A{bson.D{
			{Key: "op", Value: "u"},
			{Key: "ns", Value: "db.ts"},
			{Key: "o", Value: bson.D{{Key: "$v", Value: int32(2)}}},
			{Key: "o2", Value: bson.D{{Key: "_id", Value: "bucket1"}}},
			{Key: "ui", Value: ui},
			{Key: "isTimeseries", Value: true},
		}}}}},
	})
	assert.NoError(t, err)
	var txn ParsedLog
	assert.NoError(t, bson.Unmarshal(txnRaw, &txn))
	innerOps, err := ExtractInnerOps(&txn)
	assert.NoError(t, err)
	assert.Len(t, innerOps, 1)
	assert.True(t, innerOps[0].IsTimeseries)
	assert.Equal(t, "bucket1", GetKey(innerOps[0].Query, "_id"))
	assert.NotNil(t, innerOps[0].UI)

	// An outer flagged applyOps with unmarked inner ops must propagate the
	// viewless-target requirement without blindly setting IsTimeseries.
	outerFlaggedRaw, err := bson.Marshal(bson.D{
		{Key: "ts", Value: primitive.Timestamp{T: 300, I: 2}},
		{Key: "v", Value: 2},
		{Key: "op", Value: "c"},
		{Key: "ns", Value: "admin.$cmd"},
		{Key: "isTimeseries", Value: true},
		{Key: "o", Value: bson.D{{Key: "applyOps", Value: bson.A{bson.D{
			{Key: "op", Value: "i"},
			{Key: "ns", Value: "db.ts"},
			{Key: "o", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		}}}}},
	})
	assert.NoError(t, err)
	var outerFlagged ParsedLog
	assert.NoError(t, bson.Unmarshal(outerFlaggedRaw, &outerFlagged))
	innerOps, err = ExtractInnerOps(&outerFlagged)
	assert.NoError(t, err)
	assert.Len(t, innerOps, 1)
	assert.True(t, innerOps[0].RequiresViewlessTarget, "outer flag must survive unpacking")
	assert.False(t, innerOps[0].IsTimeseries, "unmarked inner op must not be forced to timeseries")
}

func TestDumpOmitEmpty(t *testing.T) {
	pl := &PartialLog{ParsedLog: ParsedLog{
		Timestamp: primitive.Timestamp{T: 1, I: 1},
		Version:   2,
		Operation: "c",
		Namespace: "db.$cmd",
		Object:    bson.D{{Key: "create", Value: "ts"}},
	}}
	d := pl.Dump(nil, true)
	for _, e := range d {
		assert.NotEqual(t, "isTimeseries", e.Key)
		assert.NotEqual(t, "b", e.Key)
		assert.NotEqual(t, "h", e.Key)
		assert.NotEqual(t, "ui", e.Key)
	}
	keys := map[string]struct{}{}
	for _, e := range d {
		keys[e.Key] = struct{}{}
	}
	assert.Contains(t, keys, "ts")
	assert.Contains(t, keys, "v")
	assert.Contains(t, keys, "op")
	assert.Contains(t, keys, "ns")
	assert.Contains(t, keys, "o")

	pl.IsTimeseries = true
	d = pl.Dump(nil, true)
	found := false
	for _, e := range d {
		if e.Key == "isTimeseries" {
			found = true
			assert.Equal(t, true, e.Value)
		}
	}
	assert.True(t, found)
}
