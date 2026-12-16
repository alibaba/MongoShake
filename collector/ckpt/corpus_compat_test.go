package ckpt

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// A collector taking over an existing checkpoint must decode what the previous
// release wrote. #1042 is the precedent: the failure happened in Get() before
// Update(), so rerunning full sync could not clear it.
func TestCkptCorpusDecode(t *testing.T) {
	dir := ckptCorpusDir(t)
	for _, c := range ckptCorpusCases() {
		t.Run(c.name, func(t *testing.T) {
			golden, err := os.ReadFile(filepath.Join(dir, c.name+".bson"))
			require.NoError(t, err, "golden missing: regenerate on driver v1 before the flip, never under v2")

			var got CheckpointContext
			require.NoError(t, bson.Unmarshal(golden, &got), "v2 must decode the checkpoint bytes written by driver v1")
			assert.Equal(t, c.cc, got, "goldens are driver-v1 bytes: do NOT regenerate them to make this pass")
		})
	}
}
