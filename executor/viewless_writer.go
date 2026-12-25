package executor

import (
	"errors"
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
)

// classifyCommandWriteErrors reports duplicate-key indexes only when every
// write error is a duplicate key; any non-duplicate write error or write-concern
// error becomes realErr so mixed unordered failures are never acknowledged.
func classifyCommandWriteErrors(err error) (dupIndexes []int, realErr error) {
	dupIndexes, realErr = utils.ClassifyBulkWriteErrors(err)
	if realErr == nil {
		return dupIndexes, nil
	}
	if len(dupIndexes) == 0 && utils.DuplicateKey(realErr) {
		return nil, nil
	}
	return dupIndexes, realErr
}

func selectOplogRecords(records []*OplogRecord, indexes []int) []*OplogRecord {
	if len(indexes) == 0 {
		return records
	}
	out := make([]*OplogRecord, 0, len(indexes))
	for _, idx := range indexes {
		if idx >= 0 && idx < len(records) {
			out = append(out, records[idx])
		}
	}
	if len(out) == 0 {
		return records
	}
	return out
}

// allDupErrorsOnIDIndex reports whether every write error is an E11000 on the
// _id index. Used for the benign full/incr overlap shortcut.
func allDupErrorsOnIDIndex(err error) bool {
	writeErrors, wcErr, ok := utils.InspectWriteError(err)
	if !ok || wcErr != nil || len(writeErrors) == 0 {
		return false
	}
	for _, we := range writeErrors {
		if we.Code != 11000 {
			return false
		}
		if parseDupKeyIndexName(errors.New(we.Message)) != "_id_" {
			return false
		}
	}
	return true
}

// viewlessDupSkipAllowed reports whether every duplicate-key error on the given
// indexes is acceptable under the configured skip strategy. _id_ duplicates are
// treated as already-applied during replay; secondary indexes must be explicitly
// allowlisted.
func viewlessDupSkipAllowed(database, collection string, err error, dupIndexes []int) bool {
	if len(dupIndexes) == 0 {
		return false
	}
	writeErrors, wcErr, ok := utils.InspectWriteError(err)
	if !ok || wcErr != nil || len(writeErrors) == 0 {
		return false
	}
	byIndex := make(map[int]mongo.WriteError, len(writeErrors))
	for _, we := range writeErrors {
		byIndex[we.Index] = we
	}
	for _, idx := range dupIndexes {
		we, ok := byIndex[idx]
		if !ok {
			return false
		}
		indexName := parseDupKeyIndexName(errors.New(we.Message))
		if indexName == "" {
			return false
		}
		if indexName == "_id_" {
			continue
		}
		if !shouldSkipDupKeyIndex(database, collection, indexName) {
			return false
		}
	}
	return true
}

// rawUpdateOnInsert replays a viewless insert that collided on a unique key via
// a rawData replacement/upsert, applying the matched-count check and the same
// duplicate-key strategy/overlap-window rules as the legacy updateOnInsert path.
// A duplicate-key rejection from this replacement is therefore controlled by
// dup_key_strategy: strict "error" mode propagates it, while "ignore"/"skip"
// record it as a duplicated oplog and continue.
func rawUpdateOnInsert(conn *utils.MongoCommunityConn, database, collection string,
	rec *OplogRecord, upsert bool, fullFinishTs int64, metadata ...bson.E) error {
	pLog := rec.original.partialLog
	doc, err := materializedLogObject(pLog)
	if err != nil {
		return err
	}
	var filter bson.D
	if upsert && len(pLog.DocumentKey) > 0 {
		filter = pLog.DocumentKey
	} else {
		id := pLog.ObjectKey("")
		if id == nil {
			return fmt.Errorf("insert on duplicated update _id look up failed. %v", pLog)
		}
		filter = bson.D{{Key: "_id", Value: id}}
	}
	err = rawUpdateReplacement(conn, database, collection, filter, doc, upsert, metadata...)
	if err == nil {
		return nil
	}
	if isFatalError(err) || isWriteConcernError(err) || !utils.DuplicateKey(err) {
		return err
	}
	if utils.TimeStampToInt64(pLog.Timestamp) <= fullFinishTs {
		RecordDuplicatedOplog(conn, collection, []*OplogRecord{rec})
		return nil
	}
	indexName := parseDupKeyIndexName(err)
	switch conf.Options.IncrSyncExecutorDupKeyStrategy {
	case "", utils.VarIncrSyncExecutorDupKeyStrategyIgnore:
		RecordDuplicatedOplog(conn, collection, []*OplogRecord{rec})
		return nil
	case utils.VarIncrSyncExecutorDupKeyStrategySkip:
		if indexName == "_id_" || shouldSkipDupKeyIndex(database, collection, indexName) {
			RecordDuplicatedOplog(conn, collection, []*OplogRecord{rec})
			return nil
		}
		return err
	case utils.VarIncrSyncExecutorDupKeyStrategyDeleteAndRetry:
		if indexName == "_id_" || indexName == "" {
			return err
		}
		conflictFilter := resolveConflictFilter(err, doc)
		if conflictFilter == nil {
			return err
		}
		if delErr := rawDeleteDocs(conn, database, collection, []bson.D{conflictFilter}, true, metadata...); delErr != nil {
			return delErr
		}
		return rawUpdateReplacement(conn, database, collection, filter, doc, upsert, metadata...)
	default:
		return err
	}
}
