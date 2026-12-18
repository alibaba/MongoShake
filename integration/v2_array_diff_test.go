//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	"github.com/alibaba/MongoShake/v2/oplog"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// Use explicit diffs so the server cannot turn the test into a whole-array
// replacement. Apply each one twice, as after a replay from an older checkpoint.
func TestV2ArrayDiffReplay(t *testing.T) {
	client := lzDial(t, lzEnvOr("MSHAKE_TGT_URL", "mongodb://127.0.0.1:27019"))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	defer client.Disconnect(ctx)
	coll := client.Database("arraydiff").Collection(primitive.NewObjectID().Hex())
	// A collection's collation must not affect which BSON keys are removed.
	require.NoError(t, coll.Database().CreateCollection(ctx, coll.Name(),
		options.CreateCollection().SetCollation(&options.Collation{Locale: "en", Strength: 1})))
	defer coll.Drop(ctx)

	for _, tc := range []struct{ name, before, diff, after string }{
		{
			"truncate and update sibling",
			`{"_id":1,"phase":0,"a":[0,1,2,3,4]}`,
			`{"u":{"phase":1},"sa":{"a":true,"l":4}}`,
			`{"_id":1,"phase":1,"a":[0,1,2,3]}`,
		},
		{
			"index edits and literal values",
			`{"_id":2,"a":[0,1,2,3,4,5],"b":[4,5],"old":true}`,
			`{"d":{"old":false},"i":{"tag":"$a"},"sa":{"a":true,"l":5,"u0":"$b","u3":null},"sb":{"a":true,"u1":{"n":"$$NOW"},"u2":7}}`,
			`{"_id":2,"a":["$b",1,2,null,4],"b":[4,{"n":"$$NOW"},7],"tag":"$a"}`,
		},
		{
			"nested array element and multiple truncations",
			`{"_id":3,"a":[{"keep":1,"old":0,"n":[1,2,3]},4,5],"b":[1,2]}`,
			`{"sa":{"a":true,"l":2,"s0":{"d":{"old":false},"sn":{"a":true,"l":2,"u1":9}}},"sb":{"a":true,"l":0}}`,
			`{"_id":3,"a":[{"keep":1,"n":[1,9]},4],"b":[]}`,
		},
		{
			"case-sensitive field names under case-insensitive collation",
			`{"_id":4,"obj":{"Foo":1,"foo":2,"fo":3,"fooBar":4,"x+y":5,"xxy":6},"a":[1,2]}`,
			`{"sobj":{"d":{"foo":false,"x+y":false}},"sa":{"a":true,"l":1}}`,
			`{"_id":4,"obj":{"Foo":1,"fo":3,"fooBar":4,"xxy":6},"a":[1]}`,
		},
		{
			"literal dotted and dollar keys coexist with paths",
			`{"_id":5,"x.y":0,"x":{"y":42},"$tag":0,"tag":99,"a":[0,1,2,3,4,5]}`,
			`{"u":{"x.y":1,"$tag":"$tag"},"sa":{"a":true,"l":5}}`,
			`{"_id":5,"x.y":1,"x":{"y":42},"$tag":"$tag","tag":99,"a":[0,1,2,3,4]}`,
		},
		{
			"literal insert and delete preserve unrelated keys",
			`{"_id":6,"X.Y":1,"x.y":2,"x":{"y":3},"$old":4,"a":[1,2]}`,
			`{"d":{"x.y":false,"$old":false},"i":{"$new":"$$NOW","p.q":null},"sa":{"a":true,"l":1}}`,
			`{"_id":6,"X.Y":1,"x":{"y":3},"a":[1],"$new":"$$NOW","p.q":null}`,
		},
		{
			"literal array and nested object keys",
			`{"_id":7,"a.b":[{"$x":0,"a.b":1,"keep":true},2,3],"a":{"b":[99]},"$obj":{"$items":[4,5],"name":"x"}}`,
			`{"sa.b":{"a":true,"l":2,"s0":{"d":{"a.b":false},"u":{"$x":5}}},"s$obj":{"s$items":{"a":true,"l":1}}}`,
			`{"_id":7,"a.b":[{"$x":5,"keep":true},2],"a":{"b":[99]},"$obj":{"$items":[4],"name":"x"}}`,
		},
		{
			"literal and nested updates to the same spelling",
			`{"_id":8,"x.y":0,"x":{"y":0,"$tag":0,"tag":7},"a":[1,2]}`,
			`{"u":{"x.y":1},"sx":{"u":{"y":2,"$tag":"$$REMOVE"}},"sa":{"a":true,"l":1}}`,
			`{"_id":8,"x.y":1,"x":{"y":2,"$tag":"$$REMOVE","tag":7},"a":[1]}`,
		},
		{
			"dotted update without truncation preserves the shadow path",
			`{"_id":9,"x.y":0,"x":{"y":42}}`,
			`{"u":{"x.y":1317}}`,
			`{"_id":9,"x.y":1317,"x":{"y":42}}`,
		},
		{
			"dollar update without truncation",
			`{"_id":10,"$tag":0,"tag":7}`,
			`{"u":{"$tag":7819}}`,
			`{"_id":10,"$tag":7819,"tag":7}`,
		},
		{
			"literal insert without truncation",
			`{"_id":11,"phase":0,"x":{"y":42}}`,
			`{"u":{"phase":1},"i":{"x.y":"$$NOW","":null}}`,
			`{"_id":11,"phase":1,"x":{"y":42},"x.y":"$$NOW","":null}`,
		},
		{
			"literal delete without truncation respects case",
			`{"_id":12,"X.Y":1,"x.y":2,"x":{"y":3},"$old":4,"old":5}`,
			`{"d":{"x.y":false,"$old":false}}`,
			`{"_id":12,"X.Y":1,"x":{"y":3},"old":5}`,
		},
		{
			"literal parents without truncation",
			`{"_id":13,"x.y":{"k":1},"x":{"y":{"k":2}},"$tag":[3,4],"": {"k":5}}`,
			`{"sx.y":{"u":{"k":6}},"s$tag":{"a":true,"u1":7},"s":{"u":{"k":8}}}`,
			`{"_id":13,"x.y":{"k":6},"x":{"y":{"k":2}},"$tag":[3,7],"": {"k":8}}`,
		},
		{
			"literal key in an array element without truncation",
			`{"_id":14,"phase":0,"a":[{"x.y":0,"x":{"y":42}},7]}`,
			`{"u":{"phase":1},"sa":{"a":true,"s0":{"u":{"x.y":1}}}}`,
			`{"_id":14,"phase":1,"a":[{"x.y":1,"x":{"y":42}},7]}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var before, diff, after bson.D
			require.NoError(t, bson.UnmarshalExtJSON([]byte(tc.before), false, &before))
			require.NoError(t, bson.UnmarshalExtJSON([]byte(tc.diff), false, &diff))
			require.NoError(t, bson.UnmarshalExtJSON([]byte(tc.after), false, &after))
			inserted, err := coll.InsertOne(ctx, before)
			require.NoError(t, err)
			filter := bson.D{{Key: "_id", Value: inserted.InsertedID}}
			update, err := oplog.ConvertV2Oplog("", diff)
			require.NoError(t, err)
			for attempt := 1; attempt <= 2; attempt++ {
				_, err = coll.UpdateOne(ctx, filter, update)
				require.NoError(t, err)
				var got bson.D
				require.NoError(t, coll.FindOne(ctx, filter).Decode(&got))
				require.Equal(t, after, got, "application %d", attempt)
			}
		})
	}
}
