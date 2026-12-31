package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
)

func TestCheckTargetWriteConcern(t *testing.T) {
	origin := conf.Options
	t.Cleanup(func() { conf.Options = origin })

	cases := []struct {
		name    string
		tunnel  string
		targets []string
		wantErr string
	}{
		{"default acknowledged", utils.VarTunnelDirect, []string{"mongodb://target-a/"}, ""},
		{"w=1 acknowledged", utils.VarTunnelDirect, []string{"mongodb://target-a/?w=1"}, ""},
		{"w=majority acknowledged", utils.VarTunnelDirect, []string{"mongodb://target-a/?w=majority"}, ""},
		{"w=0 rejected", utils.VarTunnelDirect, []string{"mongodb://target-a/?w=0"}, "unacknowledged write concern (w=0)"},
		{"w=0 with journal false rejected", utils.VarTunnelDirect, []string{"mongodb://target-a/?w=0&journal=false"}, "unacknowledged write concern (w=0)"},
		{"second target w=0 rejected", utils.VarTunnelDirect, []string{"mongodb://target-a/", "mongodb://target-b/?w=0"}, "tunnel.address[1]"},
		{"non-direct tunnel ignored", utils.VarTunnelKafka, []string{"mongodb://kafka/?w=0"}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conf.Options = conf.Configuration{Tunnel: tc.tunnel, TunnelAddress: tc.targets}
			err := checkTargetWriteConcern()
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestCheckConnectionRejectsTargetW0BeforeProbing(t *testing.T) {
	origin := conf.Options
	t.Cleanup(func() { conf.Options = origin })
	conf.Options = conf.Configuration{
		Tunnel:        utils.VarTunnelDirect,
		TunnelAddress: []string{"mongodb://target-a/?w=0"},
		MongoUrls:     []string{"mongodb://127.0.0.1:1/"},
	}
	err := checkConnection()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unacknowledged write concern (w=0)")
}

func TestCheckElectionWriteConcern(t *testing.T) {
	origin := conf.Options
	t.Cleanup(func() { conf.Options = origin })

	cases := []struct {
		name    string
		quorum  bool
		storage string
		url     string
		wantErr string
	}{
		{"quorum disabled ignores w=0", false, utils.VarCheckpointStorageDatabase, "mongodb://ckpt-a/?w=0", ""},
		{"quorum acknowledged", true, utils.VarCheckpointStorageDatabase, "mongodb://ckpt-a/?w=1", ""},
		{"quorum default acknowledged", true, utils.VarCheckpointStorageDatabase, "mongodb://ckpt-a/", ""},
		{"quorum w=0 rejected", true, utils.VarCheckpointStorageDatabase, "mongodb://ckpt-a/?w=0", "unacknowledged write concern (w=0)"},
		{"api storage not election store", true, utils.VarCheckpointStorageApi, "mongodb://ckpt-a/?w=0", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conf.Options = conf.Configuration{
				MasterQuorum:         tc.quorum,
				CheckpointStorage:    tc.storage,
				CheckpointStorageUrl: tc.url,
			}
			err := checkElectionWriteConcern()
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

func TestCheckConflictRejectsQuorumW0(t *testing.T) {
	origin := conf.Options
	t.Cleanup(func() { conf.Options = origin })
	conf.Options = conf.Configuration{
		MongoUrls:                []string{"mongodb://source-a/"},
		Tunnel:                   utils.VarTunnelDirect,
		TunnelAddress:            []string{"mongodb://target-a/"},
		SyncMode:                 utils.VarSyncModeIncr,
		IncrSyncMongoFetchMethod: utils.VarIncrSyncMongoFetchMethodOplog,
		MasterQuorum:             true,
		CheckpointStorage:        utils.VarCheckpointStorageDatabase,
		CheckpointStorageUrl:     "mongodb://ckpt-a/?w=0",
	}
	err := checkConflict()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "checkpoint.storage.url uses an unacknowledged write concern (w=0)")
}
