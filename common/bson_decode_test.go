package utils

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/alibaba/MongoShake/v2/unit_test_common"
)

// TestUnmarshalBSONNestedDocumentType is the decode-type-mapping anchor for the
// driver v2 flip. The golden corpora only assert ENCODING bytes and ParsedLog's
// fields are explicitly typed, so they stayed green while v2 silently changed
// the DECODED nested-document type. Production paths assert .(bson.M) on nested
// subdocuments of map destinations AND .(bson.D) on nested subdocuments of bson.D
// destinations (the v2-diff executor and DDL field order). This test pins the
// dynamic types those assertions rely on.
//
// It fails if the helper stops restoring v1 nesting: removing DefaultDocumentM
// from decodeNestedM turns the bson.M-target nested document into bson.D.
func TestUnmarshalBSONNestedDocumentType(t *testing.T) {
	// {"o": {"a": 1}} — a document with a nested subdocument.
	data, err := bson.Marshal(bson.M{"o": bson.M{"a": int32(1)}})
	require.NoError(t, err)

	t.Run("bson.M target keeps nested bson.M", func(t *testing.T) {
		var m bson.M
		require.NoError(t, UnmarshalBSON(data, &m))
		nested, ok := m["o"].(bson.M)
		require.Truef(t, ok, "nested document must be bson.M (v1 nesting), got %T", m["o"])
		require.Equal(t, int32(1), nested["a"])
	})

	t.Run("map target keeps nested map", func(t *testing.T) {
		var m map[string]interface{}
		require.NoError(t, UnmarshalBSON(data, &m))
		nested, ok := m["o"].(map[string]interface{})
		require.Truef(t, ok, "nested document must be map[string]interface{} (v1 nesting), got %T", m["o"])
		require.Equal(t, int32(1), nested["a"])
	})

	t.Run("bson.D target keeps nested bson.D", func(t *testing.T) {
		var d bson.D
		require.NoError(t, UnmarshalBSON(data, &d))
		require.Equal(t, "o", d[0].Key)
		nested, ok := d[0].Value.(bson.D)
		require.Truef(t, ok, "nested document must stay bson.D (v1 nesting / field order), got %T", d[0].Value)
		require.Equal(t, "a", nested[0].Key)
	})

	// A struct mixing bson.D and bson.M fields must give EACH field its own v1
	// nesting. This is the exact shape of oplog.Event (FullDocument bson.D vs
	// UpdateDescription bson.M) and oplog.ParsedLog (Object bson.D vs uk bson.M);
	// a single forced mode breaks one side or the other.
	t.Run("mixed struct fields keep their own nesting", func(t *testing.T) {
		mixed, err := bson.Marshal(bson.D{
			{Key: "d", Value: bson.D{{Key: "n", Value: bson.D{{Key: "x", Value: int32(1)}}}}},
			{Key: "m", Value: bson.M{"n": bson.M{"x": int32(1)}}},
		})
		require.NoError(t, err)
		var s struct {
			D bson.D `bson:"d"`
			M bson.M `bson:"m"`
		}
		require.NoError(t, UnmarshalBSON(mixed, &s))
		_, okD := s.D[0].Value.(bson.D)
		require.Truef(t, okD, "bson.D field nested must stay bson.D, got %T", s.D[0].Value)
		_, okM := s.M["n"].(bson.M)
		require.Truef(t, okM, "bson.M field nested must stay bson.M, got %T", s.M["n"])
	})
}

// TestUnmarshalBSONRejectsUndefined pins v1's rejection of BSON undefined for
// document-container destinations. v2's native dDecodeValue/mapCodec silently
// accept undefined as a zero value; the helper must keep erroring so malformed
// oplog entries (undefined o/o2) fail the eager decode path (#948).
func TestUnmarshalBSONRejectsUndefined(t *testing.T) {
	data, err := bson.Marshal(bson.D{{Key: "o", Value: bson.Undefined{}}})
	require.NoError(t, err)

	// Same shape as oplog.ParsedLog: a struct field whose type is a document
	// container receiving an undefined value.
	t.Run("bson.D field", func(t *testing.T) {
		var s struct {
			O bson.D `bson:"o"`
		}
		require.Error(t, UnmarshalBSON(data, &s))
	})
	t.Run("bson.M field", func(t *testing.T) {
		var s struct {
			O bson.M `bson:"o"`
		}
		require.Error(t, UnmarshalBSON(data, &s))
	})
	t.Run("plain map field", func(t *testing.T) {
		var s struct {
			O map[string]interface{} `bson:"o"`
		}
		require.Error(t, UnmarshalBSON(data, &s))
	})

	// v1 accepted undefined as a nested ELEMENT (interface{} destination) via
	// its type map; the golden corpus's rich_bson_types case relies on that,
	// so the guard must not reject it.
	t.Run("nested element stays accepted", func(t *testing.T) {
		nested, err := bson.Marshal(bson.D{{Key: "o", Value: bson.D{{Key: "x", Value: bson.Undefined{}}}}})
		require.NoError(t, err)
		var s struct {
			O bson.D `bson:"o"`
		}
		require.NoError(t, UnmarshalBSON(nested, &s))
		require.Equal(t, bson.Undefined{}, s.O[0].Value)
	})
}

const clientDecodeNestingTestDb = "client_decode_nesting_test"

// TestClientDecodeNestedDocumentType is the CLIENT-mediated counterpart of
// TestUnmarshalBSONNestedDocumentType. The helper above only fixes package-level
// bson.Unmarshal: SingleResult.Decode, Cursor.Decode and Cursor.All decode with
// the CLIENT's registry, so the v1 nesting rule has to be installed there too
// (ClientOptions.SetRegistry in buildClientOptions). Production asserts on those
// driver-decoded nested types — ckpt's anchor guard reads listCollections
// options.collation and listIndexes key, quorum reads currentOp inprog[0] — and
// with v2's default registry they silently see bson.D, breaking the guard's
// fail-closed behaviour and the op discovery (#948).
//
// It fails if SetRegistry is removed from the client construction: every nested
// document below then decodes as bson.D regardless of the destination container.
func TestClientDecodeNestedDocumentType(t *testing.T) {
	conn, err := NewMongoCommunityConn(unit_test_common.TestUrl, VarMongoConnectModePrimary, true,
		ReadWriteConcernDefault, ReadWriteConcernDefault, "")
	require.NoError(t, err)
	defer conn.Close()

	ctx := context.Background()
	db := conn.Client.Database(clientDecodeNestingTestDb)
	require.NoError(t, db.Drop(ctx))
	t.Cleanup(func() { _ = db.Drop(context.Background()) })
	coll := db.Collection("c")
	// Two nesting levels: the rule must hold at every depth, not just the first.
	// Insert as bson.D, NOT bson.M: the driver's map encoder iterates
	// val.MapKeys() UNSORTED (v2 bson/map_codec.go), so a map-encoded subdocument
	// reaches the server in random field order and the bson.D field-order
	// assertions below would flake. The decode destinations still vary per case.
	_, err = coll.InsertOne(ctx, bson.D{
		{Key: "_id", Value: int32(1)},
		{Key: "o", Value: bson.D{
			{Key: "a", Value: int32(1)},
			{Key: "n", Value: bson.D{{Key: "b", Value: int32(2)}}},
		}},
	})
	require.NoError(t, err)
	filter := bson.M{"_id": int32(1)}

	t.Run("SingleResult.Decode into bson.M", func(t *testing.T) {
		var m bson.M
		require.NoError(t, coll.FindOne(ctx, filter).Decode(&m))
		requireClientNestedM(t, m["o"])
	})

	t.Run("Cursor.All into []bson.M", func(t *testing.T) {
		cursor, err := coll.Find(ctx, filter)
		require.NoError(t, err)
		var docs []bson.M
		require.NoError(t, cursor.All(ctx, &docs))
		require.Len(t, docs, 1)
		requireClientNestedM(t, docs[0]["o"])
	})

	t.Run("SingleResult.Decode into bson.D", func(t *testing.T) {
		var d bson.D
		require.NoError(t, coll.FindOne(ctx, filter).Decode(&d))
		requireClientNestedD(t, lookupD(t, d, "o"))
	})

	t.Run("Cursor.All into []bson.D", func(t *testing.T) {
		cursor, err := coll.Find(ctx, filter)
		require.NoError(t, err)
		var docs []bson.D
		require.NoError(t, cursor.All(ctx, &docs))
		require.Len(t, docs, 1)
		requireClientNestedD(t, lookupD(t, docs[0], "o"))
	})

	t.Run("SingleResult.Decode into plain map", func(t *testing.T) {
		var m map[string]interface{}
		require.NoError(t, coll.FindOne(ctx, filter).Decode(&m))
		outer, ok := m["o"].(map[string]interface{})
		require.Truef(t, ok, "plain-map destination must keep nested plain maps (v1 nesting), got %T", m["o"])
		inner, ok := outer["n"].(map[string]interface{})
		require.Truef(t, ok, "second-level nested document must be a plain map too, got %T", outer["n"])
		require.Equal(t, int32(2), inner["b"])
	})

	// The exact shape the two production regressions use: a command reply decoded
	// into bson.M, then cursor -> firstBatch (bson.A) -> element -> nested field.
	// Array ELEMENTS are interface{} destinations, so they only become bson.M
	// because the enclosing bson.M decoder propagates its document mode.
	t.Run("command reply cursor.firstBatch element", func(t *testing.T) {
		var resp bson.M
		require.NoError(t, db.RunCommand(ctx, bson.D{
			{Key: "find", Value: coll.Name()},
			{Key: "filter", Value: filter},
		}).Decode(&resp))
		cursor, ok := resp["cursor"].(bson.M)
		require.Truef(t, ok, "command reply cursor must be bson.M, got %T", resp["cursor"])
		batch, ok := cursor["firstBatch"].(bson.A)
		require.Truef(t, ok, "firstBatch must be bson.A, got %T", cursor["firstBatch"])
		require.NotEmpty(t, batch)
		entry, ok := batch[0].(bson.M)
		require.Truef(t, ok, "firstBatch element must be bson.M, got %T", batch[0])
		requireClientNestedM(t, entry["o"])
	})
}

func lookupD(t *testing.T, d bson.D, key string) interface{} {
	t.Helper()
	for _, e := range d {
		if e.Key == key {
			return e.Value
		}
	}
	t.Fatalf("bson.D has no key %q: %v", key, d)
	return nil
}

func requireClientNestedM(t *testing.T, v interface{}) {
	t.Helper()
	outer, ok := v.(bson.M)
	require.Truef(t, ok, "client-decoded nested document must be bson.M (v1 nesting), got %T", v)
	require.Equal(t, int32(1), outer["a"])
	inner, ok := outer["n"].(bson.M)
	require.Truef(t, ok, "second-level nested document must be bson.M too, got %T", outer["n"])
	require.Equal(t, int32(2), inner["b"])
}

func requireClientNestedD(t *testing.T, v interface{}) {
	t.Helper()
	outer, ok := v.(bson.D)
	require.Truef(t, ok, "client-decoded nested document must stay bson.D (v1 nesting / field order), got %T", v)
	require.Equal(t, "a", outer[0].Key)
	require.Equal(t, "n", outer[1].Key)
	inner, ok := outer[1].Value.(bson.D)
	require.Truef(t, ok, "second-level nested document must stay bson.D too, got %T", outer[1].Value)
	require.Equal(t, "b", inner[0].Key)
	require.Equal(t, int32(2), inner[0].Value)
}
