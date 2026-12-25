package docsyncer

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/unit_test_common/mtest"
)

func TestCollectTimeSeriesNamespacesInScope(t *testing.T) {
	nsSet := map[utils.NS]struct{}{
		{Database: "db1", Collection: "ts1"}:   {},
		{Database: "db1", Collection: "plain"}: {},
		{Database: "db2", Collection: "ts2"}:   {},
	}
	dbSpecs := map[string][]destCollectionSpec{
		"db1": {
			{name: "ts1", kind: kindTimeSeries},
			{name: "plain", kind: kindCapped},
			{name: "ts_out_of_scope", kind: kindTimeSeries},
		},
		"db2": {
			{name: "ts2", kind: kindTimeSeries},
			{name: "ts2", kind: kindTimeSeries},
		},
	}
	got := collectTimeSeriesNamespaces(dbSpecs, nsSet)
	assert.Equal(t, []utils.NS{
		{Database: "db1", Collection: "ts1"},
		{Database: "db2", Collection: "ts2"},
	}, got)
}

func TestTargetUsesViewlessTimeSeries(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	mt.Run("fcv 9 viewless", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client}
		helloResp := mtest.CreateSuccessResponse(bson.E{Key: "maxWireVersion", Value: int32(29)})
		fcvResp := mtest.CreateSuccessResponse(bson.E{
			Key:   "featureCompatibilityVersion",
			Value: bson.D{{Key: "version", Value: "9.0"}},
		})
		mt.AddMockResponses(helloResp, fcvResp)
		viewless, err := TargetUsesViewlessTimeSeries(conn)
		require.NoError(mt, err)
		assert.True(mt, viewless)
	})
	mt.Run("legacy fcv", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client}
		helloResp := mtest.CreateSuccessResponse(bson.E{Key: "maxWireVersion", Value: int32(29)})
		fcvResp := mtest.CreateSuccessResponse(bson.E{
			Key:   "featureCompatibilityVersion",
			Value: bson.D{{Key: "version", Value: "8.3"}},
		})
		mt.AddMockResponses(helloResp, fcvResp)
		viewless, err := TargetUsesViewlessTimeSeries(conn)
		require.NoError(mt, err)
		assert.False(mt, viewless)
	})
	mt.Run("mongos 7.0 legacy skips fcv probe", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client}
		// Only hello is scripted: issuing getParameter would consume a missing
		// mock response and fail, reproducing the InvalidOptions 72 regression.
		mt.AddMockResponses(mtest.CreateSuccessResponse(
			bson.E{Key: "msg", Value: "isdbgrid"},
			bson.E{Key: "maxWireVersion", Value: int32(21)},
		))
		viewless, err := TargetUsesViewlessTimeSeries(conn)
		require.NoError(mt, err)
		assert.False(mt, viewless)
	})
	mt.Run("mongos 9.0 conservative viewless", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client}
		mt.AddMockResponses(mtest.CreateSuccessResponse(
			bson.E{Key: "msg", Value: "isdbgrid"},
			bson.E{Key: "maxWireVersion", Value: int32(29)},
		))
		viewless, err := TargetUsesViewlessTimeSeries(conn)
		require.NoError(mt, err)
		assert.True(mt, viewless)
	})
	mt.Run("replica 3.6 legacy skips fcv probe", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client}
		mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "maxWireVersion", Value: int32(6)}))
		viewless, err := TargetUsesViewlessTimeSeries(conn)
		require.NoError(mt, err)
		assert.False(mt, viewless)
	})
	mt.Run("wire 29 fcv unavailable rejects", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client}
		helloResp := mtest.CreateSuccessResponse(bson.E{Key: "maxWireVersion", Value: int32(29)})
		mt.AddMockResponses(helloResp,
			mtest.CreateCommandErrorResponse(mtest.CommandError{Code: 72, Message: "no option found to get"}))
		_, err := TargetUsesViewlessTimeSeries(conn)
		require.Error(mt, err)
	})
}
