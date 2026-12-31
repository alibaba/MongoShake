package executor

import (
	"context"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

// CommandWriter use run_command to execute command
type CommandWriter struct {
	// mongo connection
	conn *utils.MongoCommunityConn
	// init sync finish timestamp
	fullFinishTs int64
}

func (cw *CommandWriter) doInsert(database, collection string, metadata bson.E, oplogs []*OplogRecord,
	dupUpdate bool) error {
	classifyMemo := make(map[string]writerClassResult)

	var inserts []interface{}
	var normalOplogs []*OplogRecord
	var viewlessUpserts []*OplogRecord
	hasTimeseries := strings.HasPrefix(collection, utils.VarSystemBucketsPrefix)
	for _, log := range oplogs {
		pLog := log.original.partialLog
		kind, clsErr := classifyWriterOpMemo(cw.conn, pLog, database, collection, classifyMemo)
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
			if err := rawInsertDocs(cw.conn, database, collection, []bson.D{doc}, true, metadata); err != nil {
				if isFatalError(err) || isWriteConcernError(err) {
					return err
				}
				if _, realErr := classifyCommandWriteErrors(err); realErr != nil {
					l.Logger.Warnf("command_writer viewless raw insert failed: %v", err)
					return err
				}
				if dupUpdate {
					viewlessUpserts = append(viewlessUpserts, log)
					continue
				}
				if conf.Options.IncrSyncExecutorDupKeyStrategy == utils.VarIncrSyncExecutorDupKeyStrategySkip &&
					allDupErrorsOnIDIndex(err) {
					RecordDuplicatedOplog(cw.conn, collection, []*OplogRecord{log})
					continue
				}
				if handleErr := handleDupKeyOnInsert(cw.conn, database, collection,
					[]*OplogRecord{log}, err, "command_writer::viewlessInsert"); handleErr != nil {
					return handleErr
				}
				continue
			}
			l.Logger.Debugf("command_writer:: viewless raw insert %v", pLog)
			continue
		}
		newObject := pLog.ObjectValue()
		inserts = append(inserts, newObject)
		normalOplogs = append(normalOplogs, log)
		l.Logger.Debugf("command_writer:: insert %v", pLog)
	}
	if len(viewlessUpserts) > 0 {
		RecordDuplicatedOplog(cw.conn, collection, viewlessUpserts)
		l.Logger.Infof("Duplicated document found. reinsert or update to [%s.%s]", database, collection)
		if err := cw.doUpdateOnInsert(database, collection, metadata, viewlessUpserts,
			conf.Options.IncrSyncExecutorUpsert); err != nil {
			return err
		}
	}
	if len(inserts) == 0 {
		return nil
	}
	dbHandle := cw.conn.Client.Database(database)

	var err error
	insertCmd := bson.D{
		{"insert", collection},
		{"documents", inserts},
		{"ordered", ExecuteOrdered},
	}
	if !hasTimeseries && bypassDocumentValidationFor(collection) {
		insertCmd = append(insertCmd, bson.E{Key: "bypassDocumentValidation", Value: true})
	} else {
		insertCmd = append(insertCmd, bson.E{Key: "bypassDocumentValidation", Value: false})
	}
	if metadata.Key == "g" {
		insertCmd = append(insertCmd, metadata)
	}
	if err = dbHandle.RunCommand(context.Background(), insertCmd).Err(); err == nil {
		return nil
	}

	l.Logger.Warnf("doInsert failed: %v", err)
	if isFatalError(err) {
		return err
	}

	// error can be ignored
	if IgnoreError(err, "i", parseLastTimestamp(oplogs) <= cw.fullFinishTs) {
		l.Logger.Warnf("error[%v] can be ignored", err)
		return nil
	}

	dupIdx, realErr := classifyCommandWriteErrors(err)
	if realErr != nil {
		return err
	}
	dupRecords := selectOplogRecords(normalOplogs, dupIdx)
	RecordDuplicatedOplog(cw.conn, collection, dupRecords)
	if dupUpdate {
		l.Logger.Infof("Duplicated document found. reinsert or update to [%s.%s]", database, collection)
		return cw.doUpdateOnInsert(database, collection, metadata, dupRecords, conf.Options.IncrSyncExecutorUpsert)
	}
	if conf.Options.IncrSyncExecutorDupKeyStrategy == utils.VarIncrSyncExecutorDupKeyStrategySkip {
		return cw.retryInsertIndividually(database, collection, metadata, dupRecords)
	}
	return handleDupKeyOnInsert(cw.conn, database, collection, dupRecords, err, "command_writer::doInsert")
}

func (cw *CommandWriter) retryInsertIndividually(database, collection string, metadata bson.E,
	oplogs []*OplogRecord) error {
	for _, log := range oplogs {
		retryErr := cw.runSingleInsertCmd(database, collection, metadata, log.original.partialLog.ObjectValue())
		if retryErr == nil {
			continue
		}
		if !utils.DuplicateKey(retryErr) {
			return retryErr
		}
		indexName := parseDupKeyIndexName(retryErr)
		if indexName == "_id_" {
			RecordDuplicatedOplog(cw.conn, collection, []*OplogRecord{log})
			l.Logger.Infof("Duplicated document found on doInsert [%s] [%s] _id, treated as already applied",
				database, collection)
			continue
		}
		if handleErr := handleDupKeyOnInsert(cw.conn, database, collection, []*OplogRecord{log}, retryErr,
			"command_writer::retryInsertIndividually"); handleErr != nil {
			return handleErr
		}
	}
	return nil
}

func (cw *CommandWriter) runSingleInsertCmd(database, collection string, metadata bson.E, doc interface{}) error {
	insertCmd := bson.D{
		{"insert", collection},
		{"documents", []interface{}{doc}},
		{"ordered", ExecuteOrdered},
	}
	if bypassDocumentValidationFor(collection) {
		insertCmd = append(insertCmd, bson.E{Key: "bypassDocumentValidation", Value: true})
	} else {
		insertCmd = append(insertCmd, bson.E{Key: "bypassDocumentValidation", Value: false})
	}
	if metadata.Key == "g" {
		insertCmd = append(insertCmd, metadata)
	}
	return cw.conn.Client.Database(database).RunCommand(context.Background(), insertCmd).Err()
}

func (cw *CommandWriter) doUpdateOnInsert(database, collection string, metadata bson.E, oplogs []*OplogRecord,
	upsert bool) error {
	classifyMemo := make(map[string]writerClassResult)

	var updates []bson.D
	var normalOplogs []*OplogRecord
	hasTimeseries := strings.HasPrefix(collection, utils.VarSystemBucketsPrefix)
	for _, log := range oplogs {
		pLog := log.original.partialLog
		kind, clsErr := classifyWriterOpMemo(cw.conn, pLog, database, collection, classifyMemo)
		if clsErr != nil {
			return clsErr
		}
		if kind == tsKindLegacy {
			hasTimeseries = true
		}
		if kind == tsKindViewless {
			hasTimeseries = true
			if err := rawUpdateOnInsert(cw.conn, database, collection, log, upsert, cw.fullFinishTs, metadata); err != nil {
				return err
			}
			continue
		}
		// insert must have _id
		if id := pLog.ObjectKey(""); id != nil {
			updates = append(updates, bson.D{
				{"q", bson.M{"_id": id}},
				{"u", pLog.ObjectValue()},
				{"upsert", upsert},
				{"multi", false},
			})
			normalOplogs = append(normalOplogs, log)
		} else {
			l.Logger.Warnf("Insert on duplicated update _id look up failed. %v", log)
		}
		l.Logger.Debugf("command_writer:: updateOnInsert %v", pLog)
	}

	if len(updates) == 0 {
		return nil
	}

	var err error
	updateCmd := bson.D{
		{"update", collection},
		{"updates", updates},
		{"ordered", ExecuteOrdered},
	}
	if !hasTimeseries && bypassDocumentValidationFor(collection) {
		updateCmd = append(updateCmd, bson.E{Key: "bypassDocumentValidation", Value: true})
	} else {
		updateCmd = append(updateCmd, bson.E{Key: "bypassDocumentValidation", Value: false})
	}
	if metadata.Key == "g" {
		updateCmd = append(updateCmd, metadata)
	}
	if err = cw.conn.Client.Database(database).RunCommand(context.Background(), updateCmd).Err(); err == nil {
		return nil
	}

	l.Logger.Warnf("doUpdateOnInsert failed: %v", err)
	if isFatalError(err) {
		return err
	}

	// error can be ignored
	if IgnoreError(err, "u", parseLastTimestamp(normalOplogs) <= cw.fullFinishTs) {
		return nil
	}

	dupIdx, realErr := classifyCommandWriteErrors(err)
	if realErr != nil {
		return err
	}
	dupRecords := selectOplogRecords(normalOplogs, dupIdx)
	RecordDuplicatedOplog(cw.conn, collection, dupRecords)
	switch conf.Options.IncrSyncExecutorDupKeyStrategy {
	case "", utils.VarIncrSyncExecutorDupKeyStrategyIgnore:
		l.Logger.Infof("Duplicated document found on doUpdateOnInsert [%s] [%s], ignored", database, collection)
		return nil
	case utils.VarIncrSyncExecutorDupKeyStrategyDeleteAndRetry,
		utils.VarIncrSyncExecutorDupKeyStrategySkip:
		return cw.retryUpdateOnInsertIndividually(database, collection, metadata, dupRecords, upsert)
	}
	l.Logger.Errorf("Duplicated document found on doUpdateOnInsert [%s] [%s]: %v", database, collection, err)
	return err
}

func (cw *CommandWriter) retryUpdateOnInsertIndividually(database, collection string, metadata bson.E,
	oplogs []*OplogRecord, upsert bool) error {
	collectionHandle := cw.conn.Client.Database(database).Collection(collection)
	for _, log := range oplogs {
		id := log.original.partialLog.ObjectKey("")
		if id == nil {
			l.Logger.Warnf("retryUpdateOnInsertIndividually: _id look up failed. %v", log.original.partialLog)
			continue
		}
		doc := log.original.partialLog.ObjectValue()
		idFilter := bson.M{"_id": id}

		retryErr := cw.runSingleUpdateCmd(database, collection, metadata, idFilter, doc, upsert)
		if retryErr == nil {
			continue
		}
		if !utils.DuplicateKey(retryErr) {
			l.Logger.Errorf("retryUpdateOnInsertIndividually: upsert _id[%v] failed: %v", id, retryErr)
			return retryErr
		}

		indexName := parseDupKeyIndexName(retryErr)
		if conf.Options.IncrSyncExecutorDupKeyStrategy == utils.VarIncrSyncExecutorDupKeyStrategySkip {
			if indexName == "_id_" {
				RecordDuplicatedOplog(cw.conn, collection, []*OplogRecord{log})
				l.Logger.Infof("Duplicated document found on doUpdateOnInsert [%s] [%s] _id[%v], treated as already applied",
					database, collection, id)
				continue
			}
			if handleErr := handleDupKeyOnInsert(cw.conn, database, collection, []*OplogRecord{log}, retryErr,
				"command_writer::retryUpdateOnInsertIndividually"); handleErr != nil {
				return handleErr
			}
			continue
		}
		if conf.Options.IncrSyncExecutorDupKeyStrategy == utils.VarIncrSyncExecutorDupKeyStrategyError {
			return retryErr
		}

		if indexName == "_id_" {
			RecordDuplicatedOplog(cw.conn, collection, []*OplogRecord{log})
			l.Logger.Infof("Duplicated document found on doUpdateOnInsert [%s] [%s] _id[%v]",
				database, collection, id)
			continue
		}

		conflictFilter := resolveConflictFilter(retryErr, doc)
		if conflictFilter == nil {
			l.Logger.Errorf("retryUpdateOnInsertIndividually: cannot resolve conflict for index[%s] _id[%v]",
				indexName, id)
			return retryErr
		}

		l.Logger.Warnf("retryUpdateOnInsertIndividually: _id[%v] hit dup key on index[%s], "+
			"deleting conflict doc with filter[%v] and retrying", id, indexName, conflictFilter)
		if _, delErr := collectionHandle.DeleteOne(context.Background(), conflictFilter); delErr != nil {
			l.Logger.Errorf("retryUpdateOnInsertIndividually: delete conflict failed: %v", delErr)
			return delErr
		}
		if retryErr2 := cw.runSingleUpdateCmd(database, collection, metadata, idFilter, doc, upsert); retryErr2 != nil {
			l.Logger.Errorf("retryUpdateOnInsertIndividually: retry upsert _id[%v] still failed: %v", id, retryErr2)
			return retryErr2
		}
	}
	return nil
}

func (cw *CommandWriter) runSingleUpdateCmd(database, collection string, metadata bson.E,
	filter interface{}, doc interface{}, upsert bool) error {
	updateCmd := bson.D{
		{"update", collection},
		{"updates", []bson.D{{
			{"q", filter},
			{"u", doc},
			{"upsert", upsert},
			{"multi", false},
		}}},
		{"ordered", ExecuteOrdered},
	}
	if bypassDocumentValidationFor(collection) {
		updateCmd = append(updateCmd, bson.E{Key: "bypassDocumentValidation", Value: true})
	} else {
		updateCmd = append(updateCmd, bson.E{Key: "bypassDocumentValidation", Value: false})
	}
	if metadata.Key == "g" {
		updateCmd = append(updateCmd, metadata)
	}
	return cw.conn.Client.Database(database).RunCommand(context.Background(), updateCmd).Err()
}

func (cw *CommandWriter) doUpdate(database, collection string, metadata bson.E, oplogs []*OplogRecord,
	upsert bool) error {
	classifyMemo := make(map[string]writerClassResult)

	modifiersOnly := cw.conn.RequiresUpdateModifiers()
	var updates []bson.D
	var normalOplogs []*OplogRecord
	hasTimeseries := strings.HasPrefix(collection, utils.VarSystemBucketsPrefix)
	for _, log := range oplogs {
		pLog := log.original.partialLog
		kind, clsErr := classifyWriterOpMemo(cw.conn, pLog, database, collection, classifyMemo)
		if clsErr != nil {
			return clsErr
		}
		if kind == tsKindLegacy {
			hasTimeseries = true
		}
		if kind == tsKindViewless {
			hasTimeseries = true
			if err := replayUpdateViaApplyOps(cw.conn.Client, pLog); err != nil {
				l.Logger.Errorf("command_writer viewless applyOps update failed: %v", err)
				return err
			}
			continue
		}
		newObject, transErr := updateForReplay(pLog, cw.fullFinishTs, modifiersOnly)
		if transErr != nil {
			if strings.HasPrefix(collection, utils.VarSystemBucketsPrefix) {
				// transErr embeds the raw column-store binary diff, so it is left out of the log.
				l.Logger.Infof("command_writer fall back to applyOps for time-series bucket update on %s.%s", database, collection)
				if applyErr := replayUpdateViaApplyOps(cw.conn.Client, pLog); applyErr != nil {
					return applyErr
				}
				continue
			}
			l.Logger.Errorf("doUpdate run failed err[%v] org_doc[%v]", transErr, pLog)
			return transErr
		}

		updates = append(updates, bson.D{
			{"q", pLog.QueryValue()},
			{"u", newObject},
			{"upsert", upsert},
			{"multi", false}})
		normalOplogs = append(normalOplogs, log)
		l.Logger.Debugf("command_writer:: update %v", pLog)
	}

	if len(updates) == 0 {
		return nil
	}

	var err error
	updateCmd := bson.D{
		{"update", collection},
		{"updates", updates},
		{"ordered", ExecuteOrdered},
	}
	if !hasTimeseries && bypassDocumentValidationFor(collection) {
		updateCmd = append(updateCmd, bson.E{Key: "bypassDocumentValidation", Value: true})
	} else {
		updateCmd = append(updateCmd, bson.E{Key: "bypassDocumentValidation", Value: false})
	}
	if metadata.Key == "g" {
		updateCmd = append(updateCmd, metadata)
	}
	if err = cw.conn.Client.Database(database).RunCommand(context.Background(), updateCmd).Err(); err == nil {
		return nil
	}

	l.Logger.Warnf("doUpdate failed: %v", err)
	if isFatalError(err) {
		return err
	}

	// An unordered command can report a subdiff type error alongside a
	// duplicate key or ignorable path error. HasErrorCode matches any cause.
	inWindow := parseLastTimestamp(normalOplogs) <= cw.fullFinishTs
	if we, ok := err.(mongo.WriteException); ok {
		for _, failure := range we.WriteErrors {
			allowPathError := inWindow
			if modifiersOnly {
				// applyOps fallbacks can change the mapping of command indices.
				allowPathError = inWindow && len(updates) == len(normalOplogs) && failure.Index >= 0 &&
					failure.Index < len(normalOplogs) &&
					allowOverlapPathError(normalOplogs[failure.Index].original.partialLog, cw.fullFinishTs, modifiersOnly)
			}
			if !IgnoreError(failure, "u", allowPathError) && !utils.DuplicateKey(failure) {
				return err
			}
		}
	}
	if IgnoreError(err, "u", inWindow) {
		return nil
	}

	// ignore dup error
	if utils.DuplicateKey(err) {
		dupIdx, realErr := classifyCommandWriteErrors(err)
		if realErr != nil && !IgnoreError(realErr, "u", inWindow) {
			return err
		}
		RecordDuplicatedOplog(cw.conn, collection, selectOplogRecords(normalOplogs, dupIdx))
		l.Logger.Infof("Duplicated document found on doUpdateOnInsert [%s] [%s]", database, collection)
		return nil
	}
	return err
}

func (cw *CommandWriter) doDelete(database, collection string, metadata bson.E, oplogs []*OplogRecord) error {
	classifyMemo := make(map[string]writerClassResult)

	var deleted []bson.D
	var normalOplogs []*OplogRecord
	var err error
	for _, log := range oplogs {
		pLog := log.original.partialLog
		kind, clsErr := classifyWriterOpMemo(cw.conn, pLog, database, collection, classifyMemo)
		if clsErr != nil {
			return clsErr
		}
		if kind == tsKindViewless {
			doc, docErr := materializedLogObject(pLog)
			if docErr != nil {
				return docErr
			}
			if err := rawDeleteDocs(cw.conn, database, collection, []bson.D{doc}, true, metadata); err != nil {
				if isFatalError(err) {
					return err
				}
				if IgnoreError(err, "d", utils.TimeStampToInt64(pLog.Timestamp) <= cw.fullFinishTs) {
					continue
				}
				l.Logger.Errorf("command_writer viewless raw delete failed: %v", err)
				return err
			}
			l.Logger.Debugf("command_writer:: viewless raw delete %v", pLog)
			continue
		}
		deleted = append(deleted, bson.D{{"q", pLog.ObjectValue()}, {"limit", 0}})
		normalOplogs = append(normalOplogs, log)
		l.Logger.Debugf("command_writer:: delete %v", pLog)
	}
	if len(deleted) == 0 {
		return nil
	}

	deleteCmd := bson.D{
		{"delete", collection},
		{"deletes", deleted},
		{"ordered", ExecuteOrdered},
	}
	if metadata.Key == "g" {
		deleteCmd = append(deleteCmd, metadata)
	}
	if err = cw.conn.Client.Database(database).RunCommand(context.Background(), deleteCmd).Err(); err == nil {

		return nil
	}

	l.Logger.Warnf("doDelete failed: %v", err)
	if isFatalError(err) {
		return err
	}

	// error can be ignored
	if IgnoreError(err, "d", parseLastTimestamp(normalOplogs) <= cw.fullFinishTs) {
		return nil
	}

	return err
}

func (cw *CommandWriter) doCommand(database string, metadata bson.E, oplogs []*OplogRecord) error {
	for _, log := range oplogs {
		pLog := log.original.partialLog
		operation, found := oplog.ExtraCommandName(pLog.ObjectValue())
		if conf.Options.FilterDDLEnable || (found && oplog.IsSyncDataCommand(operation)) {
			if err := executeDDLLog(cw.conn, database, pLog, cw.fullFinishTs, parseLastTimestamp(oplogs), metadata); err != nil {
				return err
			}
			l.Logger.Infof("Execute command(op=c) oplog, operation [%s]", operation)
		}
		l.Logger.Debugf("command_writer:: command %v", pLog)
	}
	return nil
}
