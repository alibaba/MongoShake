package collector

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/alibaba/MongoShake/v2/collector/filter"
	"github.com/alibaba/MongoShake/v2/oplog"
)

// TestReencodeFieldFiltered guards the non-direct transport path: the deserializer
// caches Raw before FieldFilter rewrites Object, so without re-encoding, file/kafka
// tunnels would ship the original unprojected bytes (review #1066 P1).
func TestReencodeFieldFiltered(t *testing.T) {
	bl := map[string]map[string]struct{}{"db1.c1": {"big": {}}}
	f := filter.NewFieldFilter(nil, bl)
	sync := &OplogSyncer{}

	// insert carrying a blacklisted field with a unique marker
	obj := bson.D{
		{Key: "_id", Value: 1},
		{Key: "small", Value: "keep"},
		{Key: "big", Value: "LEAK_MARKER"},
	}
	parsed := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Namespace: "db1.c1", Operation: "i", Object: obj,
	}}
	raw, err := bson.Marshal(&parsed.ParsedLog)
	assert.NoError(t, err)
	generic := &oplog.GenericOplog{Raw: raw, Parsed: parsed}

	// sanity: cached Raw still contains the marker before filtering
	assert.Contains(t, string(raw), "LEAK_MARKER")

	assert.False(t, f.Filter(parsed)) // retained, projected
	assert.True(t, parsed.FieldFiltered)

	assert.NoError(t, sync.reencodeFieldFiltered([][]*oplog.GenericOplog{{generic}}))

	var got oplog.ParsedLog
	assert.NoError(t, bson.Unmarshal(generic.Raw, &got))
	assert.NotContains(t, string(generic.Raw), "LEAK_MARKER", "re-encoded Raw must drop blacklisted field")
	objBytes, err := bson.Marshal(got.Object)
	assert.NoError(t, err)
	var doc bson.M
	assert.NoError(t, bson.Unmarshal(objBytes, &doc))
	assert.Equal(t, "keep", doc["small"])
	_, hasBig := doc["big"]
	assert.False(t, hasBig)
}

// mixed update: $set on a kept field + $push truncation on a blacklisted array.
func TestReencodeFieldFilteredMixedUpdate(t *testing.T) {
	bl := map[string]map[string]struct{}{"db1.c1": {"big": {}}}
	f := filter.NewFieldFilter(nil, bl)
	sync := &OplogSyncer{}

	obj := bson.D{
		{Key: "$set", Value: bson.M{"small": "v2"}},
		{Key: "$push", Value: bson.M{"big": bson.M{"$each": bson.A{}, "$slice": 1}}},
	}
	parsed := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Namespace: "db1.c1", Operation: "u",
		Query:  bson.D{{Key: "_id", Value: 1}},
		Object: obj,
	}}
	raw, err := bson.Marshal(&parsed.ParsedLog)
	assert.NoError(t, err)
	generic := &oplog.GenericOplog{Raw: raw, Parsed: parsed}

	assert.False(t, f.Filter(parsed))
	assert.NoError(t, sync.reencodeFieldFiltered([][]*oplog.GenericOplog{{generic}}))

	var got oplog.ParsedLog
	assert.NoError(t, bson.Unmarshal(generic.Raw, &got))
	assert.NotContains(t, string(generic.Raw), "big", "blacklisted $push must not survive re-encode")
	assert.Contains(t, string(generic.Raw), "small")
}
