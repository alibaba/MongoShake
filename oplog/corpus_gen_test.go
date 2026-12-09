package oplog

import (
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type corpusCase struct {
	name string
	log  ParsedLog
	// semantic marks a payload containing a multi-key bson.M. Neither driver
	// line sorts map keys, so its byte order is random even on the same driver;
	// such cases compare values, not bytes.
	semantic bool
}

func corpusDir(t *testing.T) string {
	t.Helper()
	return filepath.Join("testdata", "driver_corpus")
}

func i64(v int64) *int64 { return &v }
func intp(v int) *int    { return &v }

// corpusCases covers every ParsedLog field whose BSON encoding could differ
// between driver lines: timestamps, binary, raw subdocuments, omitempty
// pointers in both states, maps, and the 8.0-era fields.
func corpusCases(t *testing.T) []corpusCase {
	lsid, err := bson.Marshal(bson.D{{Key: "id", Value: bson.Binary{Subtype: 0x04, Data: []byte("0123456789abcdef")}}})
	require.NoError(t, err, "marshal lsid fixture")
	prev, err := bson.Marshal(bson.D{{Key: "ts", Value: bson.Timestamp{T: 90, I: 1}}, {Key: "t", Value: int64(3)}})
	require.NoError(t, err, "marshal prevOpTime fixture")

	base := ParsedLog{
		Timestamp: bson.Timestamp{T: 1700000000, I: 7},
		Version:   2,
		Operation: "i",
		Namespace: "db.coll",
		Object:    bson.D{{Key: "_id", Value: int32(1)}, {Key: "x", Value: "hello"}},
	}

	withPtrs := base
	withPtrs.Operation = "u"
	withPtrs.Term = i64(4)
	withPtrs.Hash = i64(-1234567890123)
	withPtrs.TxnNumber = i64(99)
	withPtrs.Gid = "gid-1"
	withPtrs.FromMigrate = true
	withPtrs.Upsert = true
	withPtrs.MultiOpType = intp(1)
	withPtrs.Query = bson.D{{Key: "_id", Value: int32(1)}}
	withPtrs.DocumentKey = bson.D{{Key: "_id", Value: int32(1)}}
	withPtrs.UniqueIndexes = bson.M{"x": int32(1)}
	withPtrs.LSID = bson.Raw(lsid)
	withPtrs.PrevOpTime = bson.Raw(prev)
	withPtrs.UI = &bson.Binary{Subtype: 0x04, Data: []byte("abcdef0123456789")}

	zeroTs := base
	zeroTs.Timestamp = bson.Timestamp{}

	richTypes := base
	richTypes.Object = bson.D{
		{Key: "min", Value: bson.MinKey{}},
		{Key: "max", Value: bson.MaxKey{}},
		{Key: "oid", Value: bson.ObjectID{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11}},
		{Key: "dt", Value: bson.NewDateTimeFromTime(time.Unix(1700000000, 0).UTC())},
		{Key: "dec", Value: bson.NewDecimal128(123, 456)},
		{Key: "re", Value: bson.Regex{Pattern: "^a", Options: "i"}},
		{Key: "code", Value: bson.CodeWithScope{Code: "function(){}", Scope: bson.M{"a": int32(1)}}},
		{Key: "undef", Value: bson.Undefined{}},
		{Key: "arr", Value: bson.A{int32(1), "two", bson.D{{Key: "k", Value: "v"}}}},
		{Key: "nested", Value: bson.D{{Key: "b", Value: bson.D{{Key: "c", Value: int32(3)}}}}},
		{Key: "bool", Value: true},
		{Key: "dbl", Value: float64(1.5)},
		{Key: "bytes", Value: []byte{0xde, 0xad, 0xbe, 0xef}},
		{Key: "bin", Value: bson.Binary{Subtype: 0x80, Data: []byte{1, 2, 3, 4}}},
		{Key: "ts", Value: bson.Timestamp{T: 1700000001, I: 2}},
	}

	multiKeyUK := withPtrs
	multiKeyUK.UniqueIndexes = bson.M{"x": int32(1), "_id": int32(1), "z": int32(3)}

	return []corpusCase{
		{name: "insert_minimal", log: base},
		{name: "update_all_pointers", log: withPtrs},
		{name: "zero_timestamp", log: zeroTs},
		{name: "rich_bson_types", log: richTypes},
		{name: "multi_key_uk", log: multiKeyUK, semantic: true},
	}
}

// Regenerate with:
//
//	MSHAKE_GEN_CORPUS=1 go test ./oplog -run TestGenerateDriverCorpus -count=1
//
// Run it while go.mod still pins driver v1.17.9. The committed bytes are the
// cross-driver compatibility baseline; do not regenerate them after the flip.
func TestGenerateDriverCorpus(t *testing.T) {
	if os.Getenv("MSHAKE_GEN_CORPUS") != "1" {
		t.Skip("set MSHAKE_GEN_CORPUS=1 to regenerate the golden corpus")
	}
	// Hard gate: the goldens are the driver-v1 encoding baseline. v1 can survive
	// the flip as an indirect test dependency (mongo-tools-common links it), so
	// the presence of v2 is rejected too — otherwise regenerating would silently
	// rewrite the gate.
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		t.Fatalf("cannot read build info to verify driver v1; refusing to regenerate goldens")
	}
	// v1 presence is not sufficient: go mod tidy keeps mongo-driver v1 as an
	// indirect module (mongo-tools-common's test deps link v1's bson), so the
	// check below still passes after the flip. Reject on v2 itself.
	for _, dep := range bi.Deps {
		if dep.Path == "go.mongodb.org/mongo-driver/v2" {
			t.Fatalf("goldens are driver-v1 bytes, but this build links go.mongodb.org/mongo-driver/v2 %s; regenerating them under v2 invalidates the migration gate", dep.Version)
		}
	}
	version := "<not found>"
	for _, dep := range bi.Deps {
		if dep.Path == "go.mongodb.org/mongo-driver" {
			version = dep.Version
		}
	}
	if !strings.HasPrefix(version, "v1.") {
		t.Fatalf("goldens must come from driver v1 (found %s); regenerating them under v2 invalidates the migration gate", version)
	}
	dir := corpusDir(t)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	for _, c := range corpusCases(t) {
		raw, err := bson.Marshal(c.log)
		require.NoError(t, err, c.name)
		require.NoError(t, os.WriteFile(filepath.Join(dir, c.name+".bson"), raw, 0o644))

		ext, err := bson.MarshalExtJSON(c.log, true, true)
		require.NoError(t, err, c.name)
		require.NoError(t, os.WriteFile(filepath.Join(dir, c.name+".extjson"), ext, 0o644))
	}
}
