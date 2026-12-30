package oplog

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMarshalLegacyJSONMaterializesLazyCopy(t *testing.T) {
	raw, err := bson.Marshal(bson.D{
		{Key: "ts", Value: bson.Timestamp{T: 1, I: 2}},
		{Key: "v", Value: int32(0)},
		{Key: "op", Value: "u"},
		{Key: "ns", Value: "db.coll"},
		{Key: "o", Value: bson.D{{Key: "$set", Value: bson.D{{Key: "phase", Value: int32(1)}}}}},
		{Key: "o2", Value: bson.D{{Key: "_id", Value: int32(42)}}},
	})
	require.NoError(t, err)
	log, err := ParseRaw(raw)
	require.NoError(t, err)
	require.Nil(t, log.Object)
	require.Nil(t, log.Query)

	expected := `{"ts":{"T":1,"I":2},"t":null,"v":0,"op":"u","ns":"db.coll",` +
		`"o":[{"Key":"$set","Value":[{"Key":"phase","Value":1}]}],` +
		`"o2":[{"Key":"_id","Value":42}]}`
	got, err := log.ParsedLog.MarshalLegacyJSON()
	require.NoError(t, err)
	assert.JSONEq(t, expected, string(got))
	assert.Nil(t, log.Object, "JSON encoding must not cache the decoded object on the queued log")
	assert.Nil(t, log.Query, "JSON encoding must not cache the decoded query on the queued log")

	again, err := log.ParsedLog.MarshalLegacyJSON()
	require.NoError(t, err)
	assert.JSONEq(t, expected, string(again))
}
