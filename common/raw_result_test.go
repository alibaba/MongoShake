package utils

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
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
		// CurrentDate swallows the command error and falls back to local
		// wall-clock time when operationTime is missing, so NotZero alone
		// cannot fail. Read the server's operationTime independently on the
		// same connection and require CurrentDate to agree with it.
		raw, err := conn.Client.Database("admin").
			RunCommand(context.Background(), bson.D{{"replSetGetStatus", 1}}).Raw()
		require.NoError(t, err)
		serverT, serverI, ok := raw.Lookup("operationTime").TimestampOK()
		require.True(t, ok, "replSetGetStatus must carry operationTime")
		// The fallback hardcodes I=0 while a live replica set reports I>=1,
		// so the increment is the discriminator: the container shares the
		// host clock, putting the fallback's T inside the tolerance below.
		require.NotZero(t, serverI, "server operationTime needs a nonzero increment for I to discriminate")

		ts := conn.CurrentDate()
		assert.NotZero(t, ts.T)
		assert.NotZero(t, ts.I, "the fallback path hardcodes I=0")
		// Time advances between the two calls and the increment may differ,
		// so compare T with a small tolerance instead of exact equality.
		assert.InDelta(t, serverT, ts.T, 2,
			"CurrentDate must return the server operationTime, not a local fallback")
	})

	t.Run("IsTimeSeriesCollection", func(t *testing.T) {
		assert.False(t, conn.IsTimeSeriesCollection("admin", "system.version"))

		// Positive case: a lookup failure also returns false, so the negative
		// case alone cannot tell a broken Raw() from a correct answer.
		// Pre-existing equivalent case: community_client_test.go:114-125 (keep in sync).
		const tsColl = "raw_result_timeseries"
		db := conn.Client.Database(testDb)
		_ = db.Collection(tsColl).Drop(context.Background()) // leftover from an aborted run
		cco := options.CreateCollection().SetTimeSeriesOptions(
			options.TimeSeries().SetTimeField("ts"))
		require.NoError(t, db.CreateCollection(context.Background(), tsColl, cco))
		defer func() {
			assert.NoError(t, db.Collection(tsColl).Drop(context.Background()))
		}()
		assert.True(t, conn.IsTimeSeriesCollection(testDb, tsColl))
	})
}
