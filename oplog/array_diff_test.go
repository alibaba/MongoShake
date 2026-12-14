package oplog

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

func TestV2ArrayTruncationPreservesChanges(t *testing.T) {
	tests := []struct {
		name string
		diff string
		want string
	}{
		{
			"field before and array after",
			`{"u":{"phase":1},"sa":{"a":true,"l":255},"sb":{"a":true,"l":2}}`,
			`{"phase":{"$literal":1},"a":{"$slice":["$a",255]},"b":{"$slice":["$b",2]}}`,
		},
		{
			"literal insert and deletion",
			`{"d":{"old":false},"i":{"name":"$phase","obj":{"x":"$$NOW"}},"sa":{"a":true,"l":0}}`,
			`{"old":"$$REMOVE","name":{"$literal":"$phase"},"obj":{"$literal":{"x":"$$NOW"}},"a":{"$slice":["$a",0]}}`,
		},
		{
			"truncate and replace last retained index",
			`{"sa":{"a":true,"l":255,"u254":999},"u":{"phase":1}}`,
			`{"a":{"$concatArrays":[{"$slice":["$a",0,254]},[{"$literal":999}]]},"phase":{"$literal":1}}`,
		},
		{
			"nested field",
			`{"scontainer":{"u":{"name":"$literal"},"svalues":{"a":true,"l":2}}}`,
			`{"container":{"$mergeObjects":["$container",{"name":{"$literal":"$literal"},"values":{"$slice":["$container.values",2]}}]}}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var diff, want bson.D
			require.NoError(t, bson.UnmarshalExtJSON([]byte(tc.diff), false, &diff))
			require.NoError(t, bson.UnmarshalExtJSON([]byte(tc.want), false, &want))
			object := bson.D{{Key: "$v", Value: int32(2)}, {Key: "diff", Value: diff}}
			raw := lazyFixture(t, "u", object, bson.D{{Key: "_id", Value: 1}})
			lazy, err := ParseRaw(raw)
			require.NoError(t, err)
			for _, log := range []*ParsedLog{{Object: object}, &lazy.ParsedLog} {
				update, err := log.UpdateValue()
				require.NoError(t, err)
				require.IsType(t, mongo.Pipeline{}, update)
				expected, err := bson.Marshal(bson.D{{Key: "u", Value: mongo.Pipeline{
					{{Key: "$set", Value: want}},
				}}})
				require.NoError(t, err)
				got, err := bson.Marshal(bson.D{{Key: "u", Value: update}})
				require.NoError(t, err)
				require.Equal(t, bson.Raw(expected).String(), bson.Raw(got).String())
			}
		})
	}
}

func TestV2ArrayTruncationRejectsInvalidDiff(t *testing.T) {
	for _, input := range []string{
		`{"sa":{"a":true,"l":-1}}`,
		`{"sa":{"a":true,"l":1,"u1":5}}`,
		`{"sa":{"a":true,"l":2,"uBAD":5}}`,
		`{"sa":{"a":true,"l":2},"unknown":{}}`,
		`{"sa":{"a":true,"l":2},"sdata":{"b":{"column":1}}}`,
	} {
		var diff bson.D
		require.NoError(t, bson.UnmarshalExtJSON([]byte(input), false, &diff))
		_, err := ConvertV2Oplog("", diff)
		require.Error(t, err, input)
	}
}
