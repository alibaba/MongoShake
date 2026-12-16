package executor

import (
	"go.mongodb.org/mongo-driver/v2/bson"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
)

// buildWriteConcernDoc returns the top-level writeConcern document to attach to
// commands sent via Database.RunCommand (driver v1.9 RunCommand does not inherit
// the client's write concern).
func buildWriteConcernDoc(majorityEnabled bool, wtimeoutMs int) bson.D {
	if !majorityEnabled {
		return nil
	}
	wc := bson.D{{Key: "w", Value: "majority"}}
	if wtimeoutMs > 0 {
		wc = append(wc, bson.E{Key: "wtimeout", Value: wtimeoutMs})
	}
	return wc
}

func configuredWriteConcernDoc() bson.D {
	majority := conf.Options.IncrSyncExecutorMajorityEnable || conf.Options.FullSyncExecutorMajorityEnable
	return buildWriteConcernDoc(majority, utils.WriteConcernWTimeoutMs)
}

// withWriteConcern appends the configured writeConcern to cmd when majority
// confirmation is enabled and the command does not already carry one.
func withWriteConcern(cmd bson.D) bson.D {
	wc := configuredWriteConcernDoc()
	if len(wc) == 0 {
		return cmd
	}
	for _, e := range cmd {
		if e.Key == "writeConcern" {
			return cmd
		}
	}
	out := make(bson.D, 0, len(cmd)+1)
	out = append(out, cmd...)
	out = append(out, bson.E{Key: "writeConcern", Value: wc})
	return out
}

// withCommandMetadata appends optional command-level metadata (for example the
// oplog gid 'g') when the command does not already carry it.
func withCommandMetadata(cmd bson.D, metadata ...bson.E) bson.D {
	if len(metadata) == 0 {
		return cmd
	}
	hasKey := func(k string) bool {
		for _, e := range cmd {
			if e.Key == k {
				return true
			}
		}
		return false
	}
	out := cmd
	for _, m := range metadata {
		if m.Key == "" || hasKey(m.Key) {
			continue
		}
		if len(out) == len(cmd) {
			out = make(bson.D, 0, len(cmd)+len(metadata))
			out = append(out, cmd...)
		}
		out = append(out, m)
	}
	return out
}
