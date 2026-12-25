package executor

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
)

// extractPhysicalIndexesForViewless extracts the raw bucket index specs from a
// createIndexes (flat single-index or indexes array) or commitIndexBuild oplog.
func extractPhysicalIndexesForViewless(pLog *oplog.PartialLog) ([]bson.D, error) {
	indexesVal := oplog.GetKey(pLog.Object, "indexes")
	var docs []bson.D
	if indexesVal != nil {
		switch v := indexesVal.(type) {
		case bson.A:
			for _, ele := range v {
				switch d := ele.(type) {
				case bson.D:
					docs = append(docs, d)
				case bson.M:
					docs = append(docs, executorBsonMToD(d))
				default:
					return nil, fmt.Errorf("unsupported index element type %T", ele)
				}
			}
		case []bson.D:
			docs = append(docs, v...)
		default:
			return nil, fmt.Errorf("unsupported indexes field type %T", indexesVal)
		}
	} else {
		// flat createIndexes oplog: o = {createIndexes: coll, v, key, name, ...}
		var spec bson.D
		for i, ele := range pLog.Object {
			if i == 0 && ele.Key == "createIndexes" {
				continue
			}
			spec = append(spec, ele)
		}
		if len(spec) > 0 {
			docs = append(docs, spec)
		}
	}
	if len(docs) == 0 {
		return nil, fmt.Errorf("no physical index spec found in %s oplog", pLog.Operation)
	}
	return docs, nil
}

func viewlessCreateIndexesCommand(pLog *oplog.PartialLog, defaultDB string) (string, bson.D, error) {
	col := oplog.GetKey(pLog.Object, "createIndexes")
	if col == nil {
		col = oplog.GetKey(pLog.Object, "commitIndexBuild")
	}
	coll, ok := col.(string)
	if !ok || coll == "" {
		t := extractDDLTarget(pLog, defaultDB, "")
		coll = t.Coll
	}
	coll = strings.TrimPrefix(coll, utils.VarSystemBucketsPrefix)
	indexes, err := extractPhysicalIndexesForViewless(pLog)
	if err != nil {
		return "", nil, err
	}
	return coll, buildRawCreateIndexesCommand(coll, indexes), nil
}

func runViewlessIndexDDL(conn *utils.MongoCommunityConn, database string, pLog *oplog.PartialLog,
	metadata ...bson.E) error {
	coll, cmd, err := viewlessCreateIndexesCommand(pLog, database)
	if err != nil {
		return err
	}
	return runRawWriteCommand(conn, database, cmd, "createIndexes "+coll, metadata...)
}

func executorBsonMToD(m bson.M) bson.D {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make(bson.D, 0, len(keys))
	for _, k := range keys {
		out = append(out, bson.E{Key: k, Value: m[k]})
	}
	return out
}

// executeDDLLog runs one op:"c" log with viewless-aware handling and cache
// invalidation. Caller must only invoke it when the DDL is enabled/syncable.
func executeDDLLog(conn *utils.MongoCommunityConn, database string, pLog *oplog.PartialLog,
	fullFinishTs, lastTs int64, metadata ...bson.E) error {
	operation, _ := oplog.ExtraCommandName(pLog.Object)
	kind, err := classifyWriterOp(conn, pLog, database, "")
	if err != nil {
		return err
	}
	var runErr error
	if kind == tsKindViewless && (operation == "createIndexes" || operation == "commitIndexBuild") {
		runErr = runViewlessIndexDDL(conn, database, pLog, metadata...)
	} else {
		execLog := pLog
		if kind == tsKindViewless && !pLog.IsTimeseries {
			cp := *pLog
			cp.IsTimeseries = true
			execLog = &cp
		}
		runErr = RunCommand(database, operation, execLog, conn.Client)
	}
	runErr = classifyTargetError(runErr)
	// Any attempted DDL may change collection metadata; invalidate cache even
	// when the command is a no-op / ignored NamespaceNotFound.
	bumpTimeseriesMetaGeneration()
	if runErr == nil {
		return nil
	}
	if isFatalError(runErr) {
		return runErr
	}
	if kind == tsKindViewless && operation == "renameCollection" {
		// The precheck accepted a viewless rename. NamespaceNotFound (26) and
		// NamespaceExists (48) are ambiguous here: the source may already be
		// gone, or the destination may be an unrelated timeseries occupying the
		// name. Neither can prove the rename completed, so reject them before
		// the generic DDL ignore path; any other error must also be retried
		// rather than silently swallowed.
		if detail := viewlessRenameAmbiguousReason(runErr); detail != "" {
			t := extractDDLTarget(pLog, database, "")
			return fatalReplayf("cannot confirm whether viewless renameCollection %s.%s -> %s.%s was already applied: "+
				"target returned %s after precheck: %v",
				t.DB, t.Coll, t.RenameToDB, t.RenameToColl, detail, runErr)
		}
		return runErr
	}
	if runErr.Error() == "ns not found" {
		return nil
	}
	if IgnoreError(runErr, "c", lastTs <= fullFinishTs) {
		return nil
	}
	return runErr
}

func viewlessRenameAmbiguousReason(err error) string {
	if err == nil {
		return ""
	}
	hasCode := func(code int) bool {
		var se mongo.ServerError
		if errors.As(err, &se) && se.HasErrorCode(code) {
			return true
		}
		if writeErrors, _, ok := utils.InspectWriteError(err); ok {
			for _, we := range writeErrors {
				if we.Code == code {
					return true
				}
			}
		}
		return false
	}
	if hasCode(26) {
		return "NamespaceNotFound (code 26)"
	}
	if hasCode(48) {
		return "NamespaceExists (code 48)"
	}
	msg := strings.ToLower(strings.TrimSpace(err.Error()))
	switch {
	case msg == "ns not found":
		return "NamespaceNotFound"
	case strings.Contains(msg, "target namespace exists") || strings.Contains(msg, "already exists"):
		return "NamespaceExists"
	}
	return ""
}
