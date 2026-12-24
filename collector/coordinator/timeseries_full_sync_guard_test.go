package coordinator

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	utils "github.com/alibaba/MongoShake/v2/common"
)

func TestValidateFullSyncWithIncrTimeSeries(t *testing.T) {
	ts := []utils.NS{{Database: "db", Collection: "ts"}}
	assert.NoError(t, validateFullSyncWithIncrTimeSeries(utils.VarSyncModeFull, true, ts))
	assert.NoError(t, validateFullSyncWithIncrTimeSeries(utils.VarSyncModeAll, false, ts))
	assert.NoError(t, validateFullSyncWithIncrTimeSeries(utils.VarSyncModeAll, true, nil))

	err := validateFullSyncWithIncrTimeSeries(utils.VarSyncModeAll, true, ts)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "sync_mode=all")
	assert.Contains(t, err.Error(), "db.ts")
	assert.Contains(t, err.Error(), "duplicate")
}
