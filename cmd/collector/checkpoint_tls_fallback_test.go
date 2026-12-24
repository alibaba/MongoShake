package main

import (
	"testing"

	"github.com/stretchr/testify/require"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
)

func TestCheckConflictFallsBackCheckpointURLToSource(t *testing.T) {
	origin := conf.Options
	defer func() { conf.Options = origin }()

	conf.Options = conf.Configuration{
		Id:                 "ckpt-fallback",
		MongoUrls:          []string{"mongodb://source-a"},
		Tunnel:             utils.VarTunnelDirect,
		TunnelAddress:      []string{"127.0.0.1:9999"},
		MongoSslRootCaFile: "/ca/source.pem",
	}
	require.NoError(t, checkConflict())
	require.Equal(t, "mongodb://source-a", conf.Options.CheckpointStorageUrl)
	require.Equal(t, "/ca/source.pem", conf.Options.CheckpointStorageRootCAFile())
}

func TestCheckConflictFallsBackCheckpointURLToMongosForSharding(t *testing.T) {
	origin := conf.Options
	defer func() { conf.Options = origin }()

	conf.Options = conf.Configuration{
		Id:                 "ckpt-mongos-fallback",
		MongoUrls:          []string{"mongodb://shard1", "mongodb://shard2"},
		MongoCsUrl:         "mongodb://config-server",
		MongoSUrl:          "mongodb://mongos-a",
		Tunnel:             utils.VarTunnelDirect,
		TunnelAddress:      []string{"127.0.0.1:9999"},
		MongoSslRootCaFile: "/ca/source.pem",
	}
	require.NoError(t, checkConflict())
	require.Equal(t, "mongodb://mongos-a", conf.Options.CheckpointStorageUrl)
	require.Equal(t, "/ca/source.pem", conf.Options.CheckpointStorageRootCAFile())
}

func TestCheckConflictKeepsExplicitCheckpointURL(t *testing.T) {
	origin := conf.Options
	defer func() { conf.Options = origin }()

	conf.Options = conf.Configuration{
		Id:                                     "ckpt-explicit",
		MongoUrls:                              []string{"mongodb://source-a"},
		Tunnel:                                 utils.VarTunnelDirect,
		TunnelAddress:                          []string{"127.0.0.1:9999"},
		MongoSslRootCaFile:                     "/ca/source.pem",
		CheckpointStorageUrl:                   "mongodb://checkpoint-b",
		CheckpointStorageUrlMongoSslRootCaFile: "/ca/checkpoint.pem",
	}
	require.NoError(t, checkConflict())
	require.Equal(t, "mongodb://checkpoint-b", conf.Options.CheckpointStorageUrl)
	require.Equal(t, "/ca/checkpoint.pem", conf.Options.CheckpointStorageRootCAFile())
}
