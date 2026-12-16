package oplog

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// A $v:2 diff maps several sections to the same modifier. The generated
// command must carry each modifier exactly once: repeated keys are ambiguous in
// a command document and targets that validate the command body reject the
// whole update.
func TestV2ModifiersKeepEachOperatorOnce(t *testing.T) {
	tests := []struct {
		name string
		diff string
		want string
	}{
		{
			"insert and update share $set",
			`{"u":{"amount":15},"i":{"upd":"v2"}}`,
			`{"$set":{"amount":15,"upd":"v2"}}`,
		},
		{
			"delete and update keep separate operators",
			`{"d":{"legacy":false},"i":{"tag":"new"},"u":{"count":1}}`,
			`{"$unset":{"legacy":false},"$set":{"tag":"new","count":1}}`,
		},
		{
			"subdiff sections fold into the parent operator",
			`{"sobj":{"u":{"name":"x"},"i":{"extra":1}}}`,
			`{"$set":{"obj.name":"x","obj.extra":1}}`,
		},
		{
			"array element sections fold into one $set",
			`{"sa":{"a":true,"s0":{"u":{"count":5},"i":{"extra":"ps"}}}}`,
			`{"$set":{"a.0.count":5,"a.0.extra":"ps"}}`,
		},
		{
			"subdiff deletes fold into $unset",
			`{"d":{"legacy":false},"snest":{"d":{"gone":false}}}`,
			`{"$unset":{"legacy":false,"nest.gone":false}}`,
		},
		{
			"array element replacement folds into the parent $set",
			`{"u":{"phase":1},"sa":{"a":true,"u0":{"count":10}}}`,
			`{"$set":{"phase":1,"a.0":{"count":10}}}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var diff, want bson.D
			require.NoError(t, bson.UnmarshalExtJSON([]byte(tc.diff), false, &diff))
			require.NoError(t, bson.UnmarshalExtJSON([]byte(tc.want), false, &want))
			object := bson.D{{Key: "$v", Value: int32(2)}, {Key: "diff", Value: diff}}
			update, err := DiffUpdateOplogToNormal(object)
			require.NoError(t, err)
			require.Equal(t, want, update)

			seen := make(map[string]bool, len(update.(bson.D)))
			for _, ele := range update.(bson.D) {
				require.False(t, seen[ele.Key], "operator %s appears more than once", ele.Key)
				seen[ele.Key] = true
			}
		})
	}
}

func TestV2ModifiersDoNotMutateDiffSections(t *testing.T) {
	backing := bson.D{
		{Key: "a", Value: 1},
		{Key: "sentinel", Value: 2},
	}
	object := bson.D{
		{Key: "$v", Value: int32(2)},
		{Key: "diff", Value: bson.D{
			{Key: "u", Value: backing[:1]},
			{Key: "i", Value: bson.D{{Key: "c", Value: 3}}},
		}},
	}
	update, err := DiffUpdateOplogToNormal(object)
	require.NoError(t, err)
	require.Equal(t, bson.D{{Key: "$set", Value: bson.D{{Key: "a", Value: 1}, {Key: "c", Value: 3}}}}, update)
	require.Equal(t, bson.D{{Key: "a", Value: 1}, {Key: "sentinel", Value: 2}}, backing,
		"folding must not write into the caller's diff backing array")
}
