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

	var inserts []interface{}
	for _, log := range oplogs {
		newObject := log.original.partialLog.ObjectValue()
		inserts = append(inserts, newObject)
		l.Logger.Debugf("command_writer:: insert %v", log.original.partialLog)
	}
	dbHandle := cw.conn.Client.Database(database)

	var err error
	insertCmd := bson.D{
		{"insert", collection},
		{"documents", inserts},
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
	if err = dbHandle.RunCommand(context.Background(), insertCmd).Err(); err == nil {
		return nil
	}

	l.Logger.Warnf("doInsert failed: %v", err)

	// error can be ignored
	if IgnoreError(err, "i", parseLastTimestamp(oplogs) <= cw.fullFinishTs) {
		l.Logger.Warnf("error[%v] can be ignored", err)
		return nil
	}

	if utils.DuplicateKey(err) {
		// update on duplicated key occur
		if dupUpdate {
			RecordDuplicatedOplog(cw.conn, collection, oplogs)
			l.Logger.Infof("Duplicated document found. reinsert or update to [%s.%s]", database, collection)
			return cw.doUpdateOnInsert(database, collection, metadata, oplogs, conf.Options.IncrSyncExecutorUpsert)
		}
		if conf.Options.IncrSyncExecutorDupKeyStrategy == utils.VarIncrSyncExecutorDupKeyStrategySkip {
			return cw.retryInsertIndividually(database, collection, metadata, oplogs)
		}
		return handleDupKeyOnInsert(cw.conn, database, collection, oplogs, err, "command_writer::doInsert")
	}
	return err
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

	var updates []bson.D
	for _, log := range oplogs {
		// insert must have _id
		if id := log.original.partialLog.ObjectKey(""); id != nil {
			updates = append(updates, bson.D{
				{"q", bson.M{"_id": id}},
				{"u", log.original.partialLog.ObjectValue()},
				{"upsert", upsert},
				{"multi", false},
			})
		} else {
			l.Logger.Warnf("Insert on duplicated update _id look up failed. %v", log)
		}
		l.Logger.Debugf("command_writer:: updateOnInsert %v", log.original.partialLog)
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
	if bypassDocumentValidationFor(collection) {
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

	// error can be ignored
	if IgnoreError(err, "u", parseLastTimestamp(oplogs) <= cw.fullFinishTs) {
		return nil
	}

	if utils.DuplicateKey(err) {
		switch conf.Options.IncrSyncExecutorDupKeyStrategy {
		case "", utils.VarIncrSyncExecutorDupKeyStrategyIgnore:
			RecordDuplicatedOplog(cw.conn, collection, oplogs)
			l.Logger.Infof("Duplicated document found on doUpdateOnInsert [%s] [%s], ignored", database, collection)
			return nil
		case utils.VarIncrSyncExecutorDupKeyStrategyDeleteAndRetry,
			utils.VarIncrSyncExecutorDupKeyStrategySkip:
			return cw.retryUpdateOnInsertIndividually(database, collection, metadata, oplogs, upsert)
		}
		l.Logger.Errorf("Duplicated document found on doUpdateOnInsert [%s] [%s]: %v", database, collection, err)
		return err
	}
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

	modifiersOnly := cw.conn.RequiresUpdateModifiers()
	var updates []bson.D
	for _, log := range oplogs {
		newObject, transErr := updateForReplay(log.original.partialLog, cw.fullFinishTs, modifiersOnly)
		if transErr != nil {
			if strings.HasPrefix(collection, utils.VarSystemBucketsPrefix) {
				// transErr embeds the raw column-store binary diff, so it is left out of the log.
				l.Logger.Infof("command_writer fall back to applyOps for time-series bucket update on %s.%s", database, collection)
				if applyErr := replayUpdateViaApplyOps(cw.conn.Client, log.original.partialLog); applyErr != nil {
					return applyErr
				}
				continue
			}
			l.Logger.Errorf("doUpdate run failed err[%v] org_doc[%v]", transErr, log.original.partialLog)
			return transErr
		}

		updates = append(updates, bson.D{
			{"q", log.original.partialLog.QueryValue()},
			{"u", newObject},
			{"upsert", upsert},
			{"multi", false}})
		l.Logger.Debugf("command_writer:: update %v", log.original.partialLog)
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
	if bypassDocumentValidationFor(collection) {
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

	// An unordered command can report a subdiff type error alongside a
	// duplicate key or ignorable path error. HasErrorCode matches any cause.
	inWindow := parseLastTimestamp(oplogs) <= cw.fullFinishTs
	if we, ok := err.(mongo.WriteException); ok {
		for _, failure := range we.WriteErrors {
			allowPathError := inWindow
			if modifiersOnly {
				// applyOps fallbacks can change the mapping of command indices.
				allowPathError = inWindow && len(updates) == len(oplogs) && failure.Index >= 0 && failure.Index < len(oplogs) &&
					allowOverlapPathError(oplogs[failure.Index].original.partialLog, cw.fullFinishTs, modifiersOnly)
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
		RecordDuplicatedOplog(cw.conn, collection, oplogs)
		l.Logger.Infof("Duplicated document found on doUpdateOnInsert [%s] [%s]", database, collection)
		return nil
	}
	return err
}

func (cw *CommandWriter) doDelete(database, collection string, metadata bson.E, oplogs []*OplogRecord) error {

	var deleted []bson.D
	var err error
	for _, log := range oplogs {
		deleted = append(deleted, bson.D{{"q", log.original.partialLog.ObjectValue()}, {"limit", 0}})
		l.Logger.Debugf("command_writer:: delete %v", log.original.partialLog)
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

	// error can be ignored
	if IgnoreError(err, "d", parseLastTimestamp(oplogs) <= cw.fullFinishTs) {
		return nil
	}

	return err
}

func (cw *CommandWriter) doCommand(database string, metadata bson.E, oplogs []*OplogRecord) error {
	var err error
	for _, log := range oplogs {
		operation, found := oplog.ExtraCommandName(log.original.partialLog.Object)
		if conf.Options.FilterDDLEnable || (found && oplog.IsSyncDataCommand(operation)) {
			// execute one by one with sequence order
			if err = RunCommand(database, operation, log.original.partialLog, cw.conn.Client); err == nil {
				l.Logger.Infof("Execute command(op=c) oplog, operation[%s]", conf.Options.FilterDDLEnable,
					operation)
			} else if IgnoreError(err, "c", parseLastTimestamp(oplogs) <= cw.fullFinishTs) {
				l.Logger.Debugf("Ignore error[%v] db[%s] oplog[%v]", err, database, log.original.partialLog)
				return nil
			} else {
				return err
			}
		} else {
			// exec.batchExecutor.ReplMetric.AddFilter(1)
		}
		l.Logger.Debugf("command_writer:: command %v", log.original.partialLog)
	}
	return nil
}
