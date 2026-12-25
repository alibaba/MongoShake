package oplog

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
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
		{
			"nested literal keys with an ordinary top-level array",
			`{"sobj":{"u":{"x.y":1,"$tag":"$a"}},"sa":{"a":true,"l":1}}`,
			`{"obj":{"$mergeObjects":["$obj",{"$arrayToObject":[[
				{"k":{"$literal":"x.y"},"v":{"$literal":1}},
				{"k":{"$literal":"$tag"},"v":{"$literal":"$a"}}
			]]}]},"a":{"$slice":["$a",1]}}`,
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

func TestV2LiteralKeysWithoutTruncation(t *testing.T) {
	// One special key per diff so another field cannot trigger the fallback.
	for _, tc := range []struct{ name, diff string }{
		{"insert", `{"i":{"x.y":1}}`},
		{"update", `{"u":{"$tag":1}}`},
		{"delete", `{"d":{"x.y":false}}`},
		{"empty key", `{"u":{"":1}}`},
		{"dotted parent", `{"sx.y":{"u":{"k":1}}}`},
		{"dollar parent", `{"s$tag":{"u":{"k":1}}}`},
		{"empty parent", `{"s":{"u":{"k":1}}}`},
		{"nested key", `{"sobj":{"d":{"$tag":false}}}`},
		{"array element", `{"sa":{"a":true,"s0":{"u":{"x.y":1}}}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var diff bson.D
			require.NoError(t, bson.UnmarshalExtJSON([]byte(tc.diff), false, &diff))
			object := bson.D{{Key: "$v", Value: int32(2)}, {Key: "diff", Value: diff}}
			lazy, err := ParseRaw(lazyFixture(t, "u", object, bson.D{{Key: "_id", Value: 1}}))
			require.NoError(t, err)
			for _, log := range []*ParsedLog{{Object: object}, &lazy.ParsedLog} {
				strict, err := log.UpdateValue()
				require.NoError(t, err)
				require.IsType(t, mongo.Pipeline{}, strict)
				overlap, err := log.UpdateValueForOverlap(true)
				require.NoError(t, err)
				require.IsType(t, mongo.Pipeline{}, overlap)
			}
		})
	}
}

func TestV2OrdinaryKeysUseModifiers(t *testing.T) {
	// Path separators introduced by traversal and keys inside replacement
	// values do not require a pipeline.
	var diff, want bson.D
	require.NoError(t, bson.UnmarshalExtJSON([]byte(
		`{"sobj":{"u":{"name":"$tag","price$":{"x.y":"$$NOW"}}}}`), false, &diff))
	require.NoError(t, bson.UnmarshalExtJSON([]byte(
		`{"$set":{"obj.name":"$tag","obj.price$":{"x.y":"$$NOW"}}}`), false, &want))
	update, err := ConvertV2Oplog("", diff)
	require.NoError(t, err)
	require.Equal(t, want, update)
}

func TestV2ArrayTruncationOverlapIsPerReplay(t *testing.T) {
	var object bson.D
	require.NoError(t, bson.UnmarshalExtJSON([]byte(`{"$v":2,"diff":{"sa":{"a":true,"l":5},"sobj":{"u":{"k":1}}}}`), false, &object))
	lazy, err := ParseRaw(lazyFixture(t, "u", object, bson.D{{Key: "_id", Value: 1}}))
	require.NoError(t, err)
	for _, log := range []*ParsedLog{{Object: object}, &lazy.ParsedLog} {
		overlap, err := log.UpdateValueForOverlap(true)
		require.NoError(t, err)
		strict, err := log.UpdateValue()
		require.NoError(t, err)
		guarded := GetKey(overlap.(mongo.Pipeline)[0], "$set").(bson.D)
		normal := GetKey(strict.(mongo.Pipeline)[0], "$set").(bson.D)
		array := GetKey(GetKey(guarded, "a").(bson.D), "$cond")
		require.Equal(t, bson.A{bson.D{{Key: "$isArray", Value: "$a"}}, GetKey(normal, "a"), "$a"}, array)
		cond := GetKey(GetKey(guarded, "obj").(bson.D), "$cond").(bson.A)
		require.Equal(t, GetKey(normal, "obj"), cond[1])
		require.Equal(t, "$obj", cond[2])
	}
}

func TestV2ArrayIndexOverlapIsPerReplay(t *testing.T) {
	var object bson.D
	require.NoError(t, bson.UnmarshalExtJSON([]byte(`{"$v":2,"diff":{"sb":{"a":true,"u0":2}}}`), false, &object))
	log := &ParsedLog{Object: object}
	overlap, err := log.UpdateValueForOverlap(true)
	require.NoError(t, err)
	require.IsType(t, mongo.Pipeline{}, overlap)
	checked, err := log.UpdateValueForOverlap(false)
	require.NoError(t, err)
	require.IsType(t, mongo.Pipeline{}, checked)
	require.NotEqual(t, overlap, checked)
	strict, err := log.UpdateValue()
	require.NoError(t, err)
	require.Equal(t, bson.D{{Key: "$set", Value: bson.D{{Key: "b.0", Value: int32(2)}}}}, strict)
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
		_, err = (v2Converter{overlap: true}).convertDiff("", diff)
		require.Error(t, err, input)
		_, err = (v2Converter{overlap: true, exclusiveTarget: true}).convertDiff("", diff)
		require.Error(t, err, input)
	}
}
