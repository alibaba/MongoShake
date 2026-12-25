package oplog

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
)

// A $v:2 diff maps several sections to the same modifier. The generated
// command must carry each modifier exactly once: a document with a repeated
// "$set" or "$unset" key is not valid BSON and a target that validates the
// command body rejects the whole update.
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

			raw, err := bson.Marshal(bson.D{{Key: "o", Value: update}})
			require.NoError(t, err)
			for _, op := range []string{"$set", "$unset"} {
				require.LessOrEqual(t, strings.Count(string(raw), op), 1,
					"operator %s appears more than once in the encoded command", op)
			}
		})
	}
}
