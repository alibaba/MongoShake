package utils

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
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
