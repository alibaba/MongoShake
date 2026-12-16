package ckpt

import (
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func ckptCorpusDir(t *testing.T) string {
	t.Helper()
	return filepath.Join("testdata", "driver_corpus")
}

func ckptCorpusCases() []struct {
	name string
	cc   CheckpointContext
} {
	return []struct {
		name string
		cc   CheckpointContext
	}{
		{"typical", CheckpointContext{
			Name: "repl-1", Timestamp: 1700000000<<32 | 7, Version: 2,
			FetchMethod: "oplog", OplogDiskQueue: "queue-1",
			OplogDiskQueueFinishTs: 1700000000<<32 | 5, FullFinishTs: 1700000000<<32 | 3,
		}},
		{"zero_finish_ts", CheckpointContext{
			Name: "repl-2", Timestamp: 1, Version: 2, FetchMethod: "change_stream",
		}},
		{"init_checkpoint", CheckpointContext{
			Name: "repl-3", Timestamp: InitCheckpoint, Version: 2, FetchMethod: "oplog",
		}},
	}
}

// Regenerate with:
//
//	MSHAKE_GEN_CORPUS=1 go test ./collector/ckpt -run TestGenerateCkptCorpus -count=1
//
// Run it while go.mod still pins driver v1.17.9. The committed bytes are the
// cross-driver compatibility baseline; do not regenerate them after the flip.
func TestGenerateCkptCorpus(t *testing.T) {
	if os.Getenv("MSHAKE_GEN_CORPUS") != "1" {
		t.Skip("set MSHAKE_GEN_CORPUS=1 to regenerate the checkpoint corpus")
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
	// check below can still pass after the flip. Reject on v2 itself.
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
	dir := ckptCorpusDir(t)
	require.NoError(t, os.MkdirAll(dir, 0o755))
	for _, c := range ckptCorpusCases() {
		raw, err := bson.Marshal(c.cc)
		require.NoError(t, err, c.name)
		require.NoError(t, os.WriteFile(filepath.Join(dir, c.name+".bson"), raw, 0o644))
	}
}
