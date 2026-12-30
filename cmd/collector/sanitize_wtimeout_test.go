package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
)

func TestCheckIneffectiveOptionsWTimeoutMS(t *testing.T) {
	origin := conf.Options
	t.Cleanup(func() { conf.Options = origin })

	t.Run("source target and checkpoint warned once each", func(t *testing.T) {
		conf.Options = conf.Configuration{
			MongoUrls: []string{
				"mongodb://user:secret@source-a:27017/?w=majority&wTimeoutMS=250",
			},
			Tunnel:               utils.VarTunnelDirect,
			TunnelAddress:        []string{"mongodb://target-a:27017/?wTimeoutMS=300"},
			CheckpointStorageUrl: "mongodb://ckpt-a:27017/?wTimeoutMS=400",
		}
		warnings := checkIneffectiveOptions()
		require.Len(t, warnings, 3)
		joined := warnings[0] + "\n" + warnings[1] + "\n" + warnings[2]
		assert.Contains(t, warnings[0], "mongo_urls[0]")
		assert.Contains(t, warnings[1], "tunnel.address[0]")
		assert.Contains(t, warnings[2], "checkpoint.storage.url")
		for _, w := range warnings {
			assert.Contains(t, w, "wTimeoutMS")
			assert.NotContains(t, w, "secret")
			assert.NotContains(t, w, "user")
		}
		assert.NotEmpty(t, joined)
	})

	t.Run("duplicate source and checkpoint uri warns once", func(t *testing.T) {
		uri := "mongodb://source-a:27017/?wTimeoutMS=250"
		conf.Options = conf.Configuration{
			MongoUrls:            []string{uri},
			CheckpointStorageUrl: uri,
		}
		warnings := checkIneffectiveOptions()
		require.Len(t, warnings, 1)
		assert.Contains(t, warnings[0], "mongo_urls[0]")
	})

	t.Run("no wTimeoutMS no warnings", func(t *testing.T) {
		conf.Options = conf.Configuration{
			MongoUrls:     []string{"mongodb://source-a:27017/?w=majority"},
			Tunnel:        utils.VarTunnelDirect,
			TunnelAddress: []string{"mongodb://target-a:27017/"},
			MongoCsUrl:    "mongodb://cs-a:27017/",
			MongoSUrl:     "mongodb://s-a:27017/",
		}
		assert.Empty(t, checkIneffectiveOptions())
	})

	t.Run("non-direct tunnel address is not parsed as mongo", func(t *testing.T) {
		conf.Options = conf.Configuration{
			MongoUrls:     []string{"mongodb://source-a:27017/"},
			Tunnel:        utils.VarTunnelKafka,
			TunnelAddress: []string{"topic@kafka:9092/?wTimeoutMS=250"},
		}
		assert.Empty(t, checkIneffectiveOptions())
	})
}
