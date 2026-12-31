package quorum

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	"github.com/alibaba/MongoShake/v2/unit_test_common"
)

func TestBuildQuorumClientOptionsMapsSocketTimeoutMS(t *testing.T) {
	saved := conf.Options
	t.Cleanup(func() { conf.Options = saved })
	conf.Options = conf.Configuration{}

	opts, err := buildQuorumClientOptions("mongodb://127.0.0.1:27030/?socketTimeoutMS=100")
	require.NoError(t, err)
	require.NotNil(t, opts.Timeout)
	assert.Equal(t, 100*time.Millisecond, *opts.Timeout)

	opts, err = buildQuorumClientOptions("mongodb://127.0.0.1:27030/?timeoutMS=250&socketTimeoutMS=100")
	require.NoError(t, err)
	require.NotNil(t, opts.Timeout)
	assert.Equal(t, 250*time.Millisecond, *opts.Timeout)
}

func withUnacknowledgedWriteConcern(t *testing.T, raw string) string {
	t.Helper()
	u, err := url.Parse(raw)
	require.NoError(t, err)
	if u.Path == "" {
		u.Path = "/"
	}
	q := u.Query()
	q.Set("w", "0")
	u.RawQuery = q.Encode()
	return u.String()
}

func TestWriteElectionHeartbeatRequiresAcknowledgedResult(t *testing.T) {
	uri := testURI(t)
	unackURI := withUnacknowledgedWriteConcern(t, uri)
	if !strings.Contains(unackURI, "w=0") {
		t.Fatal("failed to add w=0 to test URI")
	}
	db := unit_test_common.UniqueTestDB("quorum_ack")
	savedID := electionObjectId
	t.Cleanup(func() { electionObjectId = savedID })
	unackID := bson.NewObjectID()
	UseElectionObjectId(unackID)

	ackConn, err := makeSessionWithContext(context.Background(), uri)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = ackConn.Client.Database(db).Drop(context.Background())
		ackConn.Close()
	})
	coll := ackConn.Client.Database(db).Collection(QUORUM_COLLECTION)
	_, err = coll.InsertOne(context.Background(), bson.M{
		"_id": unackID, "pid": 1, "host": "fixture", "heartbeat": int64(1),
	})
	require.NoError(t, err)

	unackConn, err := makeSessionWithContext(context.Background(), unackURI)
	require.NoError(t, err)
	t.Cleanup(func() { unackConn.Close() })
	unackColl := unackConn.Client.Database(db).Collection(QUORUM_COLLECTION)

	err = writeElectionHeartbeat(context.Background(), unackColl, bson.D{{"_id", unackID}})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not acknowledged")

	// Use a fresh election record for the acknowledged write: the w=0 update
	// above may still have reached the server, so sharing its document could
	// let the second assertion pass even if the acknowledged write never ran.
	ackID := bson.NewObjectID()
	UseElectionObjectId(ackID)
	_, err = coll.InsertOne(context.Background(), bson.M{
		"_id": ackID, "pid": 1, "host": "fixture", "heartbeat": int64(1),
	})
	require.NoError(t, err)
	require.NoError(t, writeElectionHeartbeat(context.Background(), coll, bson.D{{"_id", ackID}}))
	var got ElectionEntry
	require.NoError(t, coll.FindOne(context.Background(), bson.M{"_id": ackID}).Decode(&got))
	assert.NotEqual(t, int64(1), got.Heartbeat, "acknowledged heartbeat must persist")
}
