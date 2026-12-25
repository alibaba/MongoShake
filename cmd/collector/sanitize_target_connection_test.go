package main

import (
	"os"
	"testing"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/unit_test_common"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"
)

func TestStandaloneSourceRejectsMultipleSeeds(t *testing.T) {
	original := conf.Options
	t.Cleanup(func() { conf.Options = original })
	conf.Options = conf.Configuration{
		MongoConnectMode: utils.VarMongoConnectModeStandalone,
		MongoUrls:        []string{"mongodb://127.0.0.1:27017,127.0.0.1:27018"},
	}

	err := checkConnection()
	require.ErrorContains(t, err, "connect source mongodb")
	require.ErrorContains(t, err, "a direct connection cannot be made if multiple hosts are specified")
}

func TestStandaloneSourceReplicaSetTargetLive(t *testing.T) {
	source := os.Getenv("MONGOSHAKE_TEST_STANDALONE_SOURCE")
	target := os.Getenv("MONGOSHAKE_TEST_REPLICA_TARGET")
	if target == "" {
		// Reuse the 9.0 replica set as the multi-seed discovery target when the
		// dedicated variable is not set; the local env loader supplies it.
		target = unit_test_common.TestUrl90Viewless
	}
	if source == "" || target == "" {
		t.Skip("set MONGOSHAKE_TEST_STANDALONE_SOURCE and MONGOSHAKE_TEST_REPLICA_TARGET")
	}
	seeds, err := connstring.ParseAndValidate(target)
	require.NoError(t, err)
	require.Greater(t, len(seeds.Hosts), 1, "supply multiple target seeds to exercise replica-set discovery")

	original := conf.Options
	t.Cleanup(func() { conf.Options = original })
	conf.Options = conf.Configuration{
		MongoConnectMode: utils.VarMongoConnectModeStandalone,
		MongoUrls:        []string{source},
		Tunnel:           utils.VarTunnelDirect,
		TunnelAddress:    []string{target},
	}

	require.NoError(t, checkConnection())
	require.NotEmpty(t, conf.Options.TargetDBVersion)
}
