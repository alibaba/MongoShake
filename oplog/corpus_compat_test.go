package oplog

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// The disk queue (collector/syncer.go) round-trips ParsedLog through
// bson.Marshal/Unmarshal, and the Kafka tunnel emits MarshalExtJSON. Ordered
// documents must stay byte-identical across the driver migration, or a restart
// after upgrade loses data or changes the downstream wire format. Multi-key maps
// are compared semantically: neither driver line sorts map keys (A15).
func TestDriverCorpusRoundTrip(t *testing.T) {
	dir := corpusDir(t)
	for _, c := range corpusCases(t) {
		t.Run(c.name, func(t *testing.T) {
			golden, err := os.ReadFile(filepath.Join(dir, c.name+".bson"))
			require.NoError(t, err, "golden missing: regenerate on driver v1 before the flip")

			var got ParsedLog
			require.NoError(t, bson.Unmarshal(golden, &got), "v2 must decode v1-written bytes")

			if c.semantic {
				assert.Equal(t, c.log, got, "multi-key map payload must round-trip by value")
				return
			}
			remarshalled, err := bson.Marshal(got)
			require.NoError(t, err)
			assert.Equal(t, golden, remarshalled, "re-encoding must be byte-identical: goldens are driver-v1 bytes, do NOT regenerate them to make this pass")
		})
	}
}

func TestDriverCorpusExtJSON(t *testing.T) {
	dir := corpusDir(t)
	for _, c := range corpusCases(t) {
		t.Run(c.name, func(t *testing.T) {
			golden, err := os.ReadFile(filepath.Join(dir, c.name+".extjson"))
			require.NoError(t, err)

			ext, err := bson.MarshalExtJSON(c.log, true, true)
			require.NoError(t, err)

			if c.semantic {
				var want, got interface{}
				require.NoError(t, json.Unmarshal(golden, &want))
				require.NoError(t, json.Unmarshal(ext, &got))
				assert.Equal(t, want, got, "downstream-visible ExtJSON must not change by value")
				return
			}
			assert.Equal(t, string(golden), string(ext), "downstream-visible ExtJSON must not change: goldens are driver-v1 bytes, do NOT regenerate them to make this pass")
		})
	}
}
