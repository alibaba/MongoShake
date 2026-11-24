package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Guards the four callers that read a raw command result. DecodeBytes and Raw
// have identical signatures on v1; v2 removes DecodeBytes. Behaviour must not move.
func TestRawResultCallers(t *testing.T) {
	_ = InitialLogger("", "", "debug", true, 1)

	conn, err := NewMongoCommunityConn(testMongoAddress, VarMongoConnectModeSecondaryPreferred,
		true, ReadWriteConcernDefault, ReadWriteConcernDefault, "")
	require.NoError(t, err)
	defer conn.Close()

	t.Run("GetDBVersion", func(t *testing.T) {
		ver, err := GetDBVersion(conn)
		require.NoError(t, err)
		assert.NotEmpty(t, ver)
	})

	t.Run("AcquireReplicaSetName", func(t *testing.T) {
		assert.NotEmpty(t, conn.AcquireReplicaSetName())
	})

	t.Run("CurrentDate", func(t *testing.T) {
		ts := conn.CurrentDate()
		assert.NotZero(t, ts.T)
	})

	t.Run("IsTimeSeriesCollection", func(t *testing.T) {
		assert.False(t, conn.IsTimeSeriesCollection("admin", "system.version"))
	})
}
