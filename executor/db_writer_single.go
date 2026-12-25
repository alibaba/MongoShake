package executor

import (
	"context"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

// SingleWriter use general single writer interface to execute command
type SingleWriter struct {
	// mongo connection
	conn *utils.MongoCommunityConn

	// init sync finish timestamp
	fullFinishTs int64
}

// insert oplog example:
/*
{
    "op": "i",
    "ns": "test.c",
    "ui": UUID("4654d08e-db1f-4e94-9778-90aeee4feff0"),
    "o": {
        "_id": ObjectId("627a1f83b95fae5fca006bac"),
        "a": 1,
        "b": 1,
        "c": 1
    },
    "ts": Timestamp(1652170627,
    2),
    "t": NumberLong(1),
    "wall": ISODate("2022-05-10T08:17:07.558Z"),
    "v": NumberLong(2)
}
*/
func (sw *SingleWriter) doInsert(database, collection string, metadata bson.E, oplogs []*OplogRecord, dupUpdate bool) error {
	classifyMemo := make(map[string]writerClassResult)

	collectionHandle := sw.conn.Client.Database(database).Collection(collection)
	var upserts []*OplogRecord
	hasTimeseries := strings.HasPrefix(collection, utils.VarSystemBucketsPrefix)

	for _, log := range oplogs {
		pLog := log.original.partialLog
		kind, clsErr := classifyWriterOpMemo(sw.conn, pLog, database, collection, classifyMemo)
		if clsErr != nil {
			return clsErr
		}
		if kind == tsKindLegacy {
			hasTimeseries = true
		}
		if kind == tsKindViewless {
			hasTimeseries = true
			doc, docErr := materializedLogObject(pLog)
			if docErr != nil {
				return docErr
			}
			if err := rawInsertDocs(sw.conn, database, collection, []bson.D{doc}, true, metadata); err != nil {
				if isFatalError(err) || isWriteConcernError(err) {
					return err
				}
				if _, realErr := classifyCommandWriteErrors(err); realErr != nil {
					l.Logger.Errorf("viewless raw insert data[%v] failed[%v]", doc, err)
					return err
				}
				if overlapWindowSkipEnabled(sw.fullFinishTs, utils.TimeStampToInt64(pLog.Timestamp)) &&
					allDupErrorsOnIDIndex(err) {
					RecordDuplicatedOplog(sw.conn, collection, []*OplogRecord{log})
					continue
				}
				if dupUpdate {
					upserts = append(upserts, log)
					continue
				}
				if conf.Options.IncrSyncExecutorDupKeyStrategy == utils.VarIncrSyncExecutorDupKeyStrategySkip &&
					allDupErrorsOnIDIndex(err) {
					RecordDuplicatedOplog(sw.conn, collection, []*OplogRecord{log})
					continue
				}
				if handleErr := handleDupKeyOnInsert(sw.conn, database, collection, []*OplogRecord{log}, err,
					"single_writer::viewlessInsert"); handleErr != nil {
					return handleErr
				}
				continue
			}
			l.Logger.Debugf("single_writer: viewless raw insert %v", pLog)
			continue
		}
		// Time-series: use applyOps for 'system.views' insert to bypass EnforceConstraints limitation,
		// we couldn't directly insert to 'system.views' as it's protected collection
		if pLog.Operation == "i" &&
			strings.HasSuffix(pLog.Namespace, utils.VarSystemViewsCollection) {
			l.Logger.Warnf("use 'applyOps' to handle insert op to ns[%v]", pLog.Namespace)
			result := sw.conn.Client.Database("admin").RunCommand(
				nil, withWriteConcern(bson.D{{Key: "applyOps", Value: []bson.D{applyOpsDoc(pLog)}}}))
			if result.Err() != nil {
				return result.Err()
			}
			continue
		}

		opts := options.InsertOne()
		if !hasTimeseries && bypassDocumentValidationFor(collection) {
			opts = opts.SetBypassDocumentValidation(true)
		}
		if _, err := collectionHandle.InsertOne(context.Background(), pLog.ObjectValue(), opts); err != nil {

			if utils.DuplicateKey(err) {
				// Overlap-window _id duplicates are expected (#1047): the full
				// scan already carried the document at a version >= this insert
				// oplog. Skip without conversion; secondary-index conflicts keep
				// the configured strategy below.
				if overlapWindowSkipEnabled(sw.fullFinishTs, utils.TimeStampToInt64(pLog.Timestamp)) &&
					parseDupKeyIndexName(err) == "_id_" {
					RecordDuplicatedOplog(sw.conn, collection, []*OplogRecord{log})
					continue
				}
				if dupUpdate {
					upserts = append(upserts, log)
					continue
				}
				if conf.Options.IncrSyncExecutorDupKeyStrategy == utils.VarIncrSyncExecutorDupKeyStrategySkip &&
					parseDupKeyIndexName(err) == "_id_" {
					RecordDuplicatedOplog(sw.conn, collection, []*OplogRecord{log})
					continue
				}
				if handleErr := handleDupKeyOnInsert(sw.conn, database, collection, []*OplogRecord{log}, err,
					"single_writer::doInsert"); handleErr != nil {
					return handleErr
				}
				continue
			} else {
				l.Logger.Errorf("insert data[%v] failed[%v]", pLog.ObjectValue(), err)
				return err
			}
		}

		l.Logger.Debugf("single_writer: insert %v", pLog)
	}

	if len(upserts) != 0 {
		RecordDuplicatedOplog(sw.conn, collection, upserts)
		l.Logger.Infof("Duplicated document found. reinsert or update to [%s] [%s]", database, collection)
		return sw.doUpdateOnInsert(database, collection, metadata, upserts, conf.Options.IncrSyncExecutorUpsert)
	}
	return nil
}

func (sw *SingleWriter) doUpdateOnInsert(database, collection string, metadata bson.E, oplogs []*OplogRecord, upsert bool) error {
	classifyMemo := make(map[string]writerClassResult)
	type pair struct {
		id    interface{}
		data  interface{}
		index int
	}
	var updates []*pair
	hasTimeseries := strings.HasPrefix(collection, utils.VarSystemBucketsPrefix)
	for i, log := range oplogs {
		pLog := log.original.partialLog
		kind, clsErr := classifyWriterOpMemo(sw.conn, pLog, database, collection, classifyMemo)
		if clsErr != nil {
			return clsErr
		}
		if kind == tsKindLegacy {
			hasTimeseries = true
		}
		if kind == tsKindViewless {
			hasTimeseries = true
			if err := rawUpdateOnInsert(sw.conn, database, collection, log, upsert, sw.fullFinishTs, metadata); err != nil {
				return err
			}
			continue
		}
		newObject := pLog.ObjectValue()
		if upsert && len(pLog.DocumentKey) > 0 {
			updates = append(updates, &pair{id: pLog.DocumentKey, data: newObject, index: i})
		} else {
			// if upsert {
			//	l.Logger.Warnf("doUpdateOnInsert runs upsert but lack documentKey: %v", log.original.partialLog)
			// }
			// insert must have _id
			if id := pLog.ObjectKey(""); id != nil {
				updates = append(updates, &pair{id: bson.D{{"_id", id}}, data: newObject, index: i})
			} else {
				return fmt.Errorf("insert on duplicated update _id look up failed. %v", pLog)
			}
		}

		l.Logger.Debugf("single_writer: updateOnInsert %v", pLog)
	}

	if len(updates) == 0 {
		return nil
	}
	collectionHandle := sw.conn.Client.Database(database).Collection(collection)
	if upsert {
		for _, update := range updates {

			opts := options.UpdateOne().SetUpsert(true)
			if !hasTimeseries && bypassDocumentValidationFor(collection) {
				opts = opts.SetBypassDocumentValidation(true)
			}
			res, err := collectionHandle.UpdateOne(context.Background(), update.id,
				bson.D{{"$set", update.data}}, opts)
			if err != nil {
				l.Logger.Warnf("upsert _id[%v] with data[%v] meets err[%v] res[%v], try to solve",
					update.id, update.data, err, res)

				if utils.DuplicateKey(err) {
					if utils.TimeStampToInt64(oplogs[update.index].original.partialLog.Timestamp) <= sw.fullFinishTs {
						continue
					}
					if conf.Options.IncrSyncExecutorDupKeyStrategy == "" ||
						conf.Options.IncrSyncExecutorDupKeyStrategy == utils.VarIncrSyncExecutorDupKeyStrategyIgnore {
						RecordDuplicatedOplog(sw.conn, collection, []*OplogRecord{oplogs[update.index]})
						continue
					}

					resolved, delErr := deleteConflictAndRetry(collectionHandle, update.id, update.data, err, nil)
					if delErr != nil {
						return delErr
					}
					if resolved {
						retryRes, retryErr := collectionHandle.UpdateOne(context.Background(), update.id,
							bson.D{{"$set", update.data}}, opts)
						if retryErr != nil {
							l.Logger.Errorf("retry upsert _id[%v] after conflict delete still failed: %v",
								update.id, retryErr)
							return retryErr
						}
						if retryRes != nil && retryRes.MatchedCount != 1 && retryRes.UpsertedCount != 1 {
							return fmt.Errorf("retry upsert fail(MatchedCount:%d ModifiedCount:%d UpsertedCount:%d) "+
								"upsert _id[%v] with data[%v]",
								retryRes.MatchedCount, retryRes.ModifiedCount, retryRes.UpsertedCount,
								update.id, update.data)
						}
						continue
					}
				}
				if conf.Options.IncrSyncExecutorDupKeyStrategy == utils.VarIncrSyncExecutorDupKeyStrategySkip &&
					parseDupKeyIndexName(err) == "_id_" {
					RecordDuplicatedOplog(sw.conn, collection, []*OplogRecord{oplogs[update.index]})
					continue
				}
				if skip, indexName := shouldSkipDupKeyOnInsert(database, collection, err); skip {
					RecordDuplicatedOplog(sw.conn, collection, []*OplogRecord{oplogs[update.index]})
					l.Logger.Warnf("skip duplicated insert after update_on_insert failed, ns[%s.%s], index[%s], id[%v], ts[%v], err[%v]",
						database, collection, indexName, update.id, oplogs[update.index].original.partialLog.Timestamp, err)
					continue
				}

				// immutable shard key fallback: delete old document and
				// re-insert with new shard key value.
				if conf.Options.IncrSyncExecutorImmutableShardKeyFallback && utils.IsImmutableShardKeyError(err) {
					l.Logger.Warnf("single_writer doUpdateOnInsert hit immutable shard key on ns[%v.%v], _id[%v], trying delete+insert: %v",
						database, collection, update.id, err)
					if _, delErr := collectionHandle.DeleteOne(context.Background(), update.id); delErr != nil {
						return fmt.Errorf("single_writer delete+insert fallback: delete _id[%v] failed on ns[%v.%v]: %w",
							update.id, database, collection, delErr)
					}
					if _, insErr := collectionHandle.InsertOne(context.Background(), update.data); insErr != nil {
						return fmt.Errorf("single_writer delete+insert fallback: re-insert _id[%v] failed on ns[%v.%v]: %w",
							update.id, database, collection, insErr)
					}
					l.Logger.Infof("single_writer delete+insert fallback succeeded for _id[%v] on ns[%v.%v]",
						update.id, database, collection)
					continue
				}

				l.Logger.Errorf("upsert _id[%v] with data[%v] failed[%v]", update.id, update.data, err)
				return err
			}
			if res != nil {
				if res.MatchedCount != 1 && res.UpsertedCount != 1 {
					return fmt.Errorf("update fail(MatchedCount:%d ModifiedCount:%d UpsertedCount:%d) upsert _id[%v] with data[%v]",
						res.MatchedCount, res.ModifiedCount, res.UpsertedCount, update.id, update.data)
				}
			}
		}
	} else {
		for _, update := range updates {
			opts := options.UpdateOne().SetUpsert(false)
			if !hasTimeseries && bypassDocumentValidationFor(collection) {
				opts = opts.SetBypassDocumentValidation(true)
			}
			res, err := collectionHandle.UpdateOne(context.Background(), update.id,
				bson.D{{"$set", update.data}}, opts)
			if err != nil && utils.DuplicateKey(err) == false {
				l.Logger.Warnf("update _id[%v] with data[%v] meets err[%v] res[%v], try to solve",
					update.id, update.data, err, res)

				// error can be ignored
				if IgnoreError(err, "u",
					utils.TimeStampToInt64(oplogs[update.index].original.partialLog.Timestamp) <= sw.fullFinishTs) {
					continue
				}

				// immutable shard key fallback: if the update on {_id}
				// fails because of an immutable shard key field, delete
				// the old document and re-insert with the new value.
				if conf.Options.IncrSyncExecutorImmutableShardKeyFallback && utils.IsImmutableShardKeyError(err) {
					l.Logger.Warnf("single_writer doUpdateOnInsert hit immutable shard key on ns[%v.%v], _id[%v], trying delete+insert: %v",
						database, collection, update.id, err)
					// Delete old document
					if _, delErr := collectionHandle.DeleteOne(context.Background(), update.id); delErr != nil {
						return fmt.Errorf("single_writer delete+insert fallback: delete _id[%v] failed on ns[%v.%v]: %w",
							update.id, database, collection, delErr)
					}
					// Re-insert with new shard key values
					if _, insErr := collectionHandle.InsertOne(context.Background(), update.data); insErr != nil {
						return fmt.Errorf("single_writer delete+insert fallback: re-insert _id[%v] failed on ns[%v.%v]: %w",
							update.id, database, collection, insErr)
					}
					l.Logger.Infof("single_writer delete+insert fallback succeeded for _id[%v] on ns[%v.%v]",
						update.id, database, collection)
					continue
				}

				l.Logger.Errorf("update _id[%v] with data[%v] failed[%v]", update.id, update.data, err.Error())
				return err
			}
			if res != nil {
				if res.MatchedCount != 1 {
					return fmt.Errorf("update fail(MatchedCount:%d, ModifiedCount:%d) old-data[%v] with new-data[%v]",
						res.MatchedCount, res.ModifiedCount, update.id, update.data)
				}
			}
		}
	}

	return nil
}

// update oplog example:
/*
1) replace(update all):
PRIMARY> db.c.insert({"a":1,"b":1,"c":1})
PRIMARY> db.c.update({"a":1}, {"b":2})
{
    "op": "u",
    "ns": "test.c",
    "ui": UUID("4654d08e-db1f-4e94-9778-90aeee4feff0"),
    "o": {
        "_id": ObjectId("627a2492b95fae5fca006bad"),
        "b": 2
    },
    "o2": {
        "_id": ObjectId("627a2492b95fae5fca006bad")
    },
    "ts": Timestamp(1652171939,1),
    "t": NumberLong(1),
    "wall": ISODate("2022-05-10T08:38:59.701Z"),
    "v": NumberLong(2)
}
2) '$set' update:
PRIMARY> db.c.insert({"a":1,"b":1,"c":1})
PRIMARY> db.c.updateOne({"a":1}, {"$set":{"b":2}})
{
    "op": "u",
    "ns": "test.c",
    "ui": UUID("4654d08e-db1f-4e94-9778-90aeee4feff0"),
    "o": {
        "$v": 1,
        "$set": {
            "b": 3
        },
        "$unset": {
            "c": true
        }
    },
    "o2": {
        "_id": ObjectId("627a1f83b95fae5fca006bac")
    },
    "ts": Timestamp(1652170892,1),
    "t": NumberLong(1),
    "wall": ISODate("2022-05-10T08:21:32.695Z"),
    "v": NumberLong(2)
}
*/
func (sw *SingleWriter) doUpdate(database, collection string, metadata bson.E, oplogs []*OplogRecord, upsert bool) error {
	classifyMemo := make(map[string]writerClassResult)
	collectionHandle := sw.conn.Client.Database(database).Collection(collection)
	modifiersOnly := sw.conn.RequiresUpdateModifiers()
	hasTimeseries := strings.HasPrefix(collection, utils.VarSystemBucketsPrefix)

	for _, log := range oplogs {
		pLog := log.original.partialLog
		kind, clsErr := classifyWriterOpMemo(sw.conn, pLog, database, collection, classifyMemo)
		if clsErr != nil {
			return clsErr
		}
		if kind == tsKindLegacy {
			hasTimeseries = true
		}
		if kind == tsKindViewless {
			hasTimeseries = true
			if err := replayUpdateViaApplyOps(sw.conn.Client, pLog); err != nil {
				l.Logger.Errorf("viewless applyOps update failed on %s.%s: %v", database, collection, err)
				return err
			}
			continue
		}
		var update interface{}
		var err error
		var res *mongo.UpdateResult

		updateCmd := "update"
		l.Logger.Debugf("single_writer: org_doc %v", pLog)
		if log.original.partialLog.ObjectHasPrefix("$") {
			var oplogErr error
			if update, oplogErr = updateForReplay(log.original.partialLog, sw.fullFinishTs, modifiersOnly); oplogErr != nil {
				// Column-store diffs in time-series buckets need the original applyOps.
				if strings.HasPrefix(collection, utils.VarSystemBucketsPrefix) {
					// oplogErr embeds the raw column-store binary diff, so it is left out of the log.
					l.Logger.Infof("single_writer fall back to applyOps for time-series bucket update on %s.%s", database, collection)
					if applyErr := replayUpdateViaApplyOps(sw.conn.Client, log.original.partialLog); applyErr != nil {
						return applyErr
					}
					continue
				}
				l.Logger.Errorf("doUpdate run failed err[%v] org_doc[%v]", oplogErr, log.original.partialLog)
				return oplogErr
			}

			opts := options.UpdateOne()
			if upsert {
				opts.SetUpsert(true)
			}
			if !hasTimeseries && bypassDocumentValidationFor(collection) {
				opts = opts.SetBypassDocumentValidation(true)
			}
			if upsert && len(log.original.partialLog.DocumentKey) > 0 {
				res, err = collectionHandle.UpdateOne(context.Background(), log.original.partialLog.DocumentKey,
					update, opts)
			} else {
				// if upsert {
				//	l.Logger.Warnf("doUpdate runs upsert but lack documentKey: %v", log.original.partialLog)
				// }

				res, err = collectionHandle.UpdateOne(context.Background(), log.original.partialLog.QueryValue(),
					update, opts)
			}
		} else {
			update = log.original.partialLog.ObjectValue()

			opts := options.Replace()
			if upsert {
				opts.SetUpsert(true)
			}
			if !hasTimeseries && bypassDocumentValidationFor(collection) {
				opts = opts.SetBypassDocumentValidation(true)
			}
			if upsert && len(log.original.partialLog.DocumentKey) > 0 {
				res, err = collectionHandle.ReplaceOne(context.Background(), log.original.partialLog.DocumentKey,
					update, opts)
			} else {
				res, err = collectionHandle.ReplaceOne(context.Background(), log.original.partialLog.QueryValue(),
					update, opts)
			}

			updateCmd = "replace"
		}
		l.Logger.Debugf("single_writer: %s %v after_modify_doc:%v", updateCmd, update, log.original.partialLog)

		if err != nil {
			// error can be ignored
			if IgnoreError(err, "u", allowOverlapPathError(log.original.partialLog, sw.fullFinishTs, modifiersOnly)) {
				continue
			}

			if utils.DuplicateKey(err) {
				RecordDuplicatedOplog(sw.conn, collection, oplogs)
				continue
			}

			l.Logger.Errorf("doUpdate[upsert] old-data[%v] with new-data[%v] failed[%v]",
				log.original.partialLog.QueryValue(), log.original.partialLog.ObjectValue(), err)
			return err
		}
		if res != nil {
			if upsert {
				if res.MatchedCount != 1 && res.UpsertedCount != 1 {
					return fmt.Errorf("update fail(MatchedCount:%d ModifiedCount:%d UpsertedCount:%d) old-data[%v] with new-data[%v]",
						res.MatchedCount, res.ModifiedCount, res.UpsertedCount,
						log.original.partialLog.QueryValue(), log.original.partialLog.ObjectValue())
				}
			} else {
				if res.MatchedCount != 1 {
					return fmt.Errorf("update fail(MatchedCount:%d ModifiedCount:%d MatchedCount:%d) old-data[%v] with new-data[%v]",
						res.MatchedCount, res.ModifiedCount, res.MatchedCount,
						log.original.partialLog.QueryValue(), log.original.partialLog.ObjectValue())
				}
			}
		}

		l.Logger.Debugf("single_writer: after_modify_doc %v %s[%v]", log.original.partialLog, updateCmd, update)
	}

	return nil

}

// delete oplog example:
/*
{
    "op": "d",
    "ns": "test.c",
    "ui": UUID("4654d08e-db1f-4e94-9778-90aeee4feff0"),
    "o": {
        "_id": ObjectId("627a1f83b95fae5fca006bac")
    },
    "ts": Timestamp(1652171085,1),
    "t": NumberLong(1),
    "wall": ISODate("2022-05-10T08:24:45.828Z"),
    "v": NumberLong(2)
}
*/
func (sw *SingleWriter) doDelete(database, collection string, metadata bson.E, oplogs []*OplogRecord) error {
	classifyMemo := make(map[string]writerClassResult)
	collectionHandle := sw.conn.Client.Database(database).Collection(collection)
	for _, log := range oplogs {
		pLog := log.original.partialLog
		kind, clsErr := classifyWriterOpMemo(sw.conn, pLog, database, collection, classifyMemo)
		if clsErr != nil {
			return clsErr
		}
		if kind == tsKindViewless {
			doc, docErr := materializedLogObject(pLog)
			if docErr != nil {
				return docErr
			}
			if err := rawDeleteDocs(sw.conn, database, collection, []bson.D{doc}, true, metadata); err != nil {
				if isFatalError(err) {
					return err
				}
				if IgnoreError(err, "d", utils.TimeStampToInt64(pLog.Timestamp) <= sw.fullFinishTs) {
					continue
				}
				l.Logger.Errorf("viewless raw delete data[%v] failed[%v]", doc, err)
				return err
			}
			l.Logger.Debugf("single_writer: viewless raw delete %v", pLog)
			continue
		}
		if _, err := collectionHandle.DeleteOne(context.Background(), pLog.ObjectValue()); err != nil {
			l.Logger.Errorf("delete data[%v] failed[%v]", pLog.QueryValue(), err)
			return err
		}

		l.Logger.Debugf("single_writer: delete %v", pLog)
	}

	return nil
}

func (sw *SingleWriter) doCommand(database string, metadata bson.E, oplogs []*OplogRecord) error {
	for _, log := range oplogs {
		pLog := log.original.partialLog
		operation, found := oplog.ExtraCommandName(pLog.ObjectValue())
		if conf.Options.FilterDDLEnable || (found && oplog.IsSyncDataCommand(operation)) {
			if err := executeDDLLog(sw.conn, database, pLog, sw.fullFinishTs, parseLastTimestamp(oplogs), metadata); err != nil {
				return err
			}
			l.Logger.Infof("Execute command (op==c) oplog, operation [%s]", operation)
		}
		l.Logger.Debugf("single_writer: command %v", pLog)
	}
	return nil
}
