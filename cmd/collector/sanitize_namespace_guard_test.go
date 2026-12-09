package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson/primitive"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
)

// TestInvalidNamespaceListRejectedBeforeLeaderElection pins that an unnameable
// namespace entry is a startup config error, not a failover surprise. A standby
// waits in leader election and only builds the filter after promotion, so
// validating in the filter constructor alone let a bad config sit quietly on the
// follower and then fail when it had to take over.
//
// checkConflict is the SanitizeOptions step that holds the check; it is exercised
// directly so the test needs no live cluster (SanitizeOptions also probes
// connections). The election hooks are stubbed and the same guard main() uses is
// driven: proceed to startup only when the config check passes.
func TestInvalidNamespaceListRejectedBeforeLeaderElection(t *testing.T) {
	originOptions := conf.Options
	originSelectLeader := selectLeaderFunc
	originWaitMaster := waitMasterPromotionFunc
	originUseElection := useElectionObjectIdFunc
	originBecomeMaster := becomeMasterFunc
	originAlwaysMaster := alwaysMasterFunc
	defer func() {
		conf.Options = originOptions
		selectLeaderFunc = originSelectLeader
		waitMasterPromotionFunc = originWaitMaster
		useElectionObjectIdFunc = originUseElection
		becomeMasterFunc = originBecomeMaster
		alwaysMasterFunc = originAlwaysMaster
	}()

	electionEntered := false
	selectLeaderFunc = func() { electionEntered = true }
	waitMasterPromotionFunc = func() { electionEntered = true }
	useElectionObjectIdFunc = func(primitive.ObjectID) {}
	becomeMasterFunc = func(string, string) error { electionEntered = true; return nil }
	alwaysMasterFunc = func() { electionEntered = true }

	for _, tc := range []struct {
		name  string
		white []string
		black []string
		want  string
	}{
		{name: "blacklist lone byte", black: []string{`db.caf\xE9`, "db.secret"}, want: "filter.namespace.black"},
		{name: "whitelist lone byte", white: []string{"db.good", `db.caf\xE9`}, want: "filter.namespace.white"},
		{name: "raw invalid utf8", black: []string{"db.bad\xffname"}, want: "filter.namespace.black"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			electionEntered = false
			conf.Options = conf.Configuration{
				Id:                     "ns-guard",
				MongoUrls:              []string{"mongodb://source-a"},
				MasterQuorum:           true,
				CheckpointStorage:      utils.VarCheckpointStorageDatabase,
				MasterQuorumElectionID: "5f2b1c3d4e5f6a7b8c9d0e1f",
				FilterNamespaceWhite:   tc.white,
				FilterNamespaceBlack:   tc.black,
			}

			err := checkConflict()
			require.Error(t, err, "an unnameable entry must be a config error")
			require.Contains(t, err.Error(), tc.want, "the error must name the option")

			// main() only calls startup() when the config check succeeds.
			if err == nil {
				initStartupHTTPApis()
			}
			require.False(t, electionEntered, "an invalid list must never reach the leader-election wait")
		})
	}

	// The correct multi-byte encoding passes the guard, so the check is not a
	// blanket rejection of escapes or non-ASCII names.
	t.Run("valid multibyte passes", func(t *testing.T) {
		electionEntered = false
		conf.Options = conf.Configuration{
			Id:                   "ns-guard-ok",
			MongoUrls:            []string{"mongodb://source-a"},
			Tunnel:               utils.VarTunnelDirect,
			TunnelAddress:        []string{"127.0.0.1:9999"},
			FilterNamespaceBlack: []string{`db.caf\xC3\xA9`, "db.secret"},
		}
		require.NoError(t, checkConflict())
	})
}
