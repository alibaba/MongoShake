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
)

// Use explicit diffs so the server cannot turn the test into a whole-array
// replacement. Apply each one twice, as after a replay from an older checkpoint.
func TestV2ArrayDiffReplay(t *testing.T) {
	client := lzDial(t, lzEnvOr("MSHAKE_TGT_URL", "mongodb://127.0.0.1:27019"))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	defer client.Disconnect(ctx)
	coll := client.Database("arraydiff").Collection(primitive.NewObjectID().Hex())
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
