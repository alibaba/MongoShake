package executor

import (
	"context"
	"fmt"
	"math"
	"strings"

	nimo "github.com/gugemichael/nimo4go"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

const (
	versionMark       = "$v"
	uuidMark          = "ui"
	shardKeyUpdateErr = "Document shard key value updates that cause the doc to move shards must be sent with write batch of size 1"
)

type BasicWriter interface {
	// insert operation
	doInsert(database, collection string, metadata bson.E, oplogs []*OplogRecord, dupUpdate bool) error

	// update when insert duplicated
	doUpdateOnInsert(database, collection string, metadata bson.E, oplogs []*OplogRecord, upsert bool) error

	// update operation
	doUpdate(database, collection string, metadata bson.E, oplogs []*OplogRecord, upsert bool) error

	// delete operation
	doDelete(database, collection string, metadata bson.E, oplogs []*OplogRecord) error

	/*
	 * command operation
	 * Generally speaking, we should use `applyOps` command in mongodb to insert these data,
	 * but this way will make the oplog in the target bigger than the source.
	 * In the following two cases, this will raise error:
	 *    1. mongoshake cascade: the oplog will be bigger every time go through mongoshake
	 *    2. the oplog is near 16MB(the oplog max threshold), use `applyOps` command will
	 *       make the oplog bigger than 16MB so that rejected by the target mongodb.
	 */
	doCommand(database string, metadata bson.E, oplogs []*OplogRecord) error
}

// NewDbWriter return a new writer, could be:
// 1) SingleWriter;
// 2) BulkWriter; (by default for MongoDB3.2+)
// 3) CommandWriter; (for gid enabled)
func NewDbWriter(conn *utils.MongoCommunityConn, metadata bson.E, bulkInsert bool, fullFinishTs int64) BasicWriter {
	if !bulkInsert { // bulk insertion disable
		// l.Logger.Infof("db writer create: SingleWriter")
		return &SingleWriter{conn: conn, fullFinishTs: fullFinishTs}
	} else if metadata.Key == "g" { // has gid
		// l.Logger.Infof("db writer create: CommandWriter")
		return &CommandWriter{conn: conn, fullFinishTs: fullFinishTs}
	}
	// l.Logger.Infof("db writer create: BulkWriter")
	return &BulkWriter{conn: conn, fullFinishTs: fullFinishTs} // bulk insertion enable
}

// nativeDDLName maps an oplog DDL op name to the command DocumentDB accepts.
// Only dropIndexes is a real command: deleteIndex / deleteIndexes / dropIndex are
// legacy oplog spellings that applyOps understood but a direct command rejects
// with CommandNotFound (#1041).
func nativeDDLName(operation string) string {
	switch operation {
	case "deleteIndex", "deleteIndexes", "dropIndex":
		return "dropIndexes"
	}
	return operation
}

// nativeDDLCommand unwraps a namespace-scoped DDL oplog into the command itself,
// dropping the envelope keys a direct command must not carry. Amazon DocumentDB
// does not implement applyOps, so DDL has to be replayed this way (#1041).
func nativeDDLCommand(log *oplog.PartialLog) bson.D {
	cmd := bson.D{}
	for _, ele := range log.Object {
		if utils.ApplyOpsFilter(ele.Key) {
			continue
		}
		// The source oplog records renameCollection with stayTemp: false, a
		// field only meaningful to the server that wrote it. A target that does
		// not accept the field rejects the whole command as an unknown field,
		// which stalls every later operation on the same replay worker.
		if isRenameStayTempFalse(log, ele) {
			continue
		}
		cmd = append(cmd, ele)
	}
	if len(cmd) > 0 {
		cmd[0].Key = nativeDDLName(cmd[0].Key)
	}
	return cmd
}

// isRenameStayTempFalse reports a renameCollection oplog entry's stayTemp: false,
// the value the source records for every ordinary rename. A true value is a real
// temp-collection rename and is kept for the target to handle.
func isRenameStayTempFalse(log *oplog.PartialLog, ele primitive.E) bool {
	if ele.Key != "stayTemp" {
		return false
	}
	if log == nil || oplog.GetKey(log.Object, "renameCollection") == nil {
		return false
	}
	value, ok := ele.Value.(bool)
	return ok && !value
}

// withoutRenameStayTempFalse drops the source-only stayTemp: false argument from a
// renameCollection command. A true value is a real temp-collection rename and is
// passed through for the target to handle.
func withoutRenameStayTempFalse(cmd bson.D) bson.D {
	for _, ele := range cmd {
		if ele.Key != "stayTemp" {
			continue
		}
		if value, ok := ele.Value.(bool); ok && !value {
			return oplog.RemoveFiled(cmd, "stayTemp")
		}
	}
	return cmd
}

func RunCommand(database, operation string, log *oplog.PartialLog, client *mongo.Client) error {
	defer l.Logger.Debugf("RunCommand run DDL: %v", log.Dump(nil, true))
	dbHandler := client.Database(database)
	l.Logger.Infof("RunCommand run DDL with type[%s]", operation)
	var err error
	switch operation {
	case "createIndexes":
		/*
		 * after v3.6, the given oplog should have uuid when run applyOps with createIndexes.
		 * so we modify oplog base this ref:
		 * https://docs.mongodb.com/manual/reference/command/createIndexes/#dbcmd.createIndexes
		 * Note: Here we have to handle original createIndex oplog (only 1 index) or
		 * createIndexes oplog (maybe multi indexes) converted from change events.
		 */
		var innerBsonD, command bson.D
		var indexes bson.A
		var ok bool
		for i, ele := range log.Object {
			if i == 0 {
				nimo.AssertTrue(ele.Key == "createIndexes", "should panic when ele.Name != 'createIndexes'")
			} else if ele.Key == "indexes" {
				indexes, ok = ele.Value.(bson.A)
				if !ok {
					err = fmt.Errorf("unexpected createIndexes oplog:%v", log)
				}
			} else {
				// "o" : { "createIndexes" : "test", "v" : 2, "key" : { "a" : "hashed" }, "name" : "a_hashed" }
				innerBsonD = append(innerBsonD, ele)
			}
		}
		command = append(command, log.Object[0]) // createIndexes
		if len(indexes) != 0 {
			command = append(command, primitive.E{Key: "indexes", Value: indexes})
		} else {
			command = append(command, primitive.E{
				Key: "indexes",
				Value: []bson.D{ // only has 1 bson.D
					innerBsonD,
				},
			})
		}
		err = dbHandler.RunCommand(nil, withWriteConcern(command)).Err()
	case "commitIndexBuild":
		/*
			If multiple indexes are created, 'commitIndexBuild' only generate one oplog,
			however 'createIndexes' will generate multi oplogs.
				{
					"op" : "c",
					"ns" : "test.$cmd",
					"ui" : UUID("617ffe90-6dac-4e71-b570-1825422c1896"),
					"o" : {
						"commitIndexBuild" : "car",
						"indexBuildUUID" : UUID("4e9b7457-b612-42bb-bbad-bd6e9a2d63a7"),
						"indexes" : [
							{ "v" : 2, "key" : { "count" : 1 }, "name" : "count_1" },
							{ "v" : 2, "key" : { "type" : 1 }, "name" : "type_1" }
						]},
					"ts" : Timestamp(1653620229, 6),
					"t" : NumberLong(1),
					"v" : NumberLong(2),
					"wall" : ISODate("2022-05-27T02:57:09.187Z")
				}
				Equivalent 'createIndexes' command:
				> db.car.createIndexes([{"count":1},{"type":1}])
				{
					"ts": Timestamp(1653620582, 3),
					"t": NumberLong(2),
					"h": NumberLong(0),
					"v": 2,
					"op": "c",
					"ns": "test.$cmd",
					"ui": UUID("51d35827-e8b5-4891-8818-41326718505d"),
					"wall": ISODate("2022-05-27T03:03:02.282Z"),
					"o": {
						"createIndexes": "car",
						"v": 2,
						"key": {"type": 1},
						"name": "type_1"
					}
				}
				{
					"ts": Timestamp(1653620582, 2),
					"t": NumberLong(2),
					"h": NumberLong(0),
					"v": 2,
					"op": "c",
					"ns": "test.$cmd",
					"ui": UUID("51d35827-e8b5-4891-8818-41326718505d"),
					"wall": ISODate("2022-05-27T03:03:02.281Z"),
					"o": {
						"createIndexes": "car",
						"v": 2,
						"key": {"count": 1},
						"name": "count_1"
					}
				}
		*/
		collName := log.Object[0].Value.(string)
		nimo.AssertTrue(log.Object[0].Key == "commitIndexBuild",
			"should panic when ele.Name != 'commitIndexBuild'")
		// Time-series: if indexes contain originalSpec, convert to createIndexes on the
		// logical collection using originalSpec (which has logical field names).
		// MongoDB server will automatically map logical fields to physical bucket fields.
		if hasOriginalSpec(log.Object) {
			logicalColl := strings.TrimPrefix(collName, utils.VarSystemBucketsPrefix)
			logicalIndexes := extractOriginalSpecs(log.Object)
			command := bson.D{
				{Key: "createIndexes", Value: logicalColl},
				{Key: "indexes", Value: logicalIndexes},
			}
			l.Logger.Infof("RunCommand commitIndexBuild with originalSpec, converted to createIndexes on "+
				"logical collection [%s.%s]: %v", database, logicalColl, command)
			err = dbHandler.RunCommand(nil, withWriteConcern(command)).Err()
			break
		}

		var command bson.D
		command = append(command, primitive.E{
			Key:   "createIndexes",
			Value: collName,
		})
		for _, ele := range log.Object {
			if ele.Key == "indexes" {
				command = append(command, primitive.E{
					Key:   "indexes",
					Value: ele.Value,
				})
			}
		}

		nimo.AssertTrue(len(command) >= 2, "createIndexes command must at least have two elements")
		l.Logger.Debugf("RunCommand commitIndexBuild oplog after conversion[%v]", command)
		err = dbHandler.RunCommand(nil, withWriteConcern(command)).Err()
	case "applyOps":
		/*
		 * Strictly speaking, we should handle applyOps nested case, but it is
		 * complicate to fulfill, so we just use "applyOps" to run the command directly.
		 */
		var ops []bson.D
		ops, err = oplog.NormalizeApplyOps(log.Object)
		if err != nil {
			return err
		}

		var store bson.D
		for _, ele := range log.Object {
			if utils.ApplyOpsFilter(ele.Key) {
				continue
			}
			if ele.Key == "applyOps" {
				// Reaching here with pLog.IsTimeseries=true implies every inner op is a
				// viewless time-series op: batcher unpacks non-transaction and parallel
				// transaction applyOps per inner op, and aggregate applyOps reaching the
				// writer are config.* transactions that contain no time-series ops. If
				// batching ever allows mixed namespaces here, tag each inner op based on
				// its own classification instead of propagating the outer flag.
				for i, doc := range ops {
					doc = oplog.RemoveFiled(doc, uuidMark)
					if log.IsTimeseries && oplog.GetKey(doc, "isTimeseries") == nil {
						doc = append(doc, bson.E{Key: "isTimeseries", Value: true})
					}
					ops[i] = doc
				}
				ele.Value = ops
			}
			store = append(store, ele)
		}
		err = dbHandler.RunCommand(nil, withWriteConcern(store)).Err()
	case "dropDatabase":
		err = dbHandler.Drop(nil)
	case "renameCollection":
		// handle '"dropTarget": UUID("52c1c147-2408-4d96-9d0f-889a759ab079")' in object,
		// change to {dropTarget: true} as described in:
		// https://www.mongodb.com/docs/v5.0/reference/method/db.collection.renameCollection/
		tmpCmd := log.Object
		if log.Object != nil && oplog.GetKey(log.Object, "dropTarget") != nil {
			oplog.SetFiled(tmpCmd, "dropTarget", true)
		}
		if conf.Options.IsDocumentDBTarget() {
			// Targets without the field reject the whole command as an unknown
			// field, and the worker then retries it forever.
			tmpCmd = withoutRenameStayTempFalse(tmpCmd)
		}
		err = client.Database("admin").RunCommand(nil, withWriteConcern(tmpCmd)).Err()
	case "create":
		if oplog.GetKey(log.Object, "autoIndexId") != nil &&
			oplog.GetKey(log.Object, "idIndex") != nil {
			// exits "autoIndexId" and "idIndex", remove "autoIndexId"
			log.Object = oplog.RemoveFiled(log.Object, "autoIndexId")
		}
		fallthrough
	case "collMod":
		fallthrough
	case "drop":
		fallthrough
	case "deleteIndex":
		fallthrough
	case "deleteIndexes":
		fallthrough
	case "dropIndex":
		fallthrough
	case "dropIndexes":
		if conf.Options.IsDocumentDBTarget() {
			cmd := nativeDDLCommand(log)
			l.Logger.Infof("run native %s on DocumentDB target: %v", operation, cmd)
			err = dbHandler.RunCommand(nil, withWriteConcern(cmd)).Err()
			if err != nil && nativeDDLName(operation) == "dropIndexes" &&
				dropIndexesByName(cmd) && isIndexNotFound(err) {
				// applyOps accepts dropping an index that is already gone, the native
				// command reports IndexNotFound. Replaying after a restart must not
				// stall on it, so treat it as already applied.
				l.Logger.Warnf("native %s on DocumentDB target: index is already absent, "+
					"treating as applied: %v", operation, err)
				err = nil
			}
			if err != nil {
				l.Logger.Errorf("run native %s[%v] on DocumentDB target failed: %v", operation, cmd, err)
			}
			break
		}
		// using applyOps directly, refer to mongo-tools:HandleNonTxnOp
		//
		// The source collection uuid (log.UI) is deliberately left out. applyOps
		// resolves a command by uuid when one is supplied, and the target owns
		// its own collection uuids: a source uuid that names nothing there makes
		// drop / collMod / dropIndex(es) a silent no-op, and makes create rename
		// the existing target collection to tmp<rand>.create before building a
		// new empty one in its place (#1039). A replay is namespace-scoped, so
		// the command is sent without it.
		doc := bson.M{}
		doc["ts"] = log.Timestamp
		if log.Version > 0 {
			doc["v"] = log.Version
		}
		doc["op"] = log.Operation
		if log.Gid != "" {
			doc["g"] = log.Gid
		}
		doc["ns"] = log.Namespace
		if log.Object != nil && len(log.Object) > 0 {
			doc["o"] = log.Object
		}
		if log.Query != nil && len(log.Query) > 0 {
			doc["o2"] = log.Query
		}
		if log.IsTimeseries {
			doc["isTimeseries"] = true
		}
		l.Logger.Infof("run applyOps for %s: %v", operation, doc)
		err = client.Database("admin").RunCommand(context.Background(),
			withWriteConcern(bson.D{{"applyOps", []interface{}{doc}}}), nil).Err()
		if err != nil {
			l.Logger.Errorf("run applyOps[%v] for %s failed: %v", doc, operation, err)
			return err
		}
	case "convertToCapped":
		fallthrough
	case "emptycapped":
		fallthrough

		// NOTE: below commands are carefully-constructed oplogs transformed from change events which could call
		// 'runCommand()' directly, this does not mean that these exist in the native MongoDB oplog.
	case "shardCollection":
		fallthrough
	case "reshardCollection":
		fallthrough
	case "refineCollectionShardKey":
		if !oplog.IsRunOnAdminCommand(operation) {
			err = dbHandler.RunCommand(nil, withWriteConcern(log.Object)).Err()
		} else {
			err = client.Database("admin").RunCommand(nil, withWriteConcern(log.Object)).Err()
		}
	default:
		l.Logger.Infof("type[%s] not found, use applyOps", operation)

		// filter log.Object
		var rec bson.D
		for _, ele := range log.Object {
			if utils.ApplyOpsFilter(ele.Key) {
				continue
			}

			rec = append(rec, ele)
		}
		log.Object = rec // reset log.Object

		var store bson.D
		store = append(store, primitive.E{
			Key: "applyOps",
			Value: []bson.D{
				log.Dump(nil, true),
			},
		})
		err = dbHandler.RunCommand(nil, withWriteConcern(store)).Err()
	}

	return err
}

// dropIndexesByName reports whether the command drops one index by name. Only that
// form is idempotent: DocumentDB also answers IndexNotFound for a mismatched key
// pattern or a name list it applied only part of, and in those cases indexes
// survive, so the error must not be swallowed.
func dropIndexesByName(cmd bson.D) bool {
	for _, ele := range cmd {
		if ele.Key == "index" {
			_, ok := ele.Value.(string)
			return ok
		}
	}
	return false
}

// isIndexNotFound reports the server's IndexNotFound (27), which a replayed
// dropIndexes raises once the index is already gone.
func isIndexNotFound(err error) bool {
	er, ok := err.(mongo.ServerError)
	return ok && er.HasErrorCode(27)
}

// IgnoreError return true if error can be ignored
// https://github.com/mongodb/mongo/blob/master/src/mongo/base/error_codes.yml
func IgnoreError(err error, op string, isFullSyncStage bool) bool {
	if err == nil {
		return true
	}
	if isFatalError(err) {
		return false
	}

	codeIgnorable := func(code int) bool {
		switch op {
		case "u":
			return isFullSyncStage && (code == 28 || code == 211) // PathNotViable or KeyNotFound
		case "ui":
			return isFullSyncStage && code == 11000 // DuplicateKey
		case "d":
			return code == 26 // NamespaceNotFound
		case "c":
			// NamespaceNotFound / NamespaceExists / IndexNotFound
			return code == 26 || code == 27 || code == 48
		default:
			return false
		}
	}

	if writeErrors, wcErr, ok := utils.InspectWriteError(err); ok {
		if wcErr != nil {
			return false
		}
		if len(writeErrors) > 0 {
			for _, we := range writeErrors {
				if !codeIgnorable(we.Code) {
					return false
				}
			}
			return true
		}
	}

	er, ok := err.(mongo.ServerError)
	if !ok {
		return false
	}
	switch op {
	case "i":
		/*if isFullSyncStage {
			if err == 11000 { // DuplicateKey
				continue
			}
		}*/
	case "u":
		if isFullSyncStage {
			if er.HasErrorCode(28) || er.HasErrorCode(211) { // PathNotViable or KeyNotFound
				return true
			}
		}
	case "ui":
		if isFullSyncStage {
			if er.HasErrorCode(11000) { // DuplicateKey
				return true
			}
		}
	case "d":
		if er.HasErrorCode(26) { // NamespaceNotFound
			return true
		}
	case "c":
		if er.HasErrorCode(26) || er.HasErrorCode(27) || er.HasErrorCode(48) {
			return true
		}
	default:
		return false
	}

	return false
}

// A batch can cross the full/incremental boundary. The timestamp bounds the
// overlap per update, but cannot establish who wrote the target document.
func inFiniteOverlap(log *oplog.PartialLog, fullFinishTs int64) bool {
	ts := utils.TimeStampToInt64(log.Timestamp)
	return ts > 0 && ts <= fullFinishTs && fullFinishTs != math.MaxInt64
}

func updateForReplay(log *oplog.PartialLog, fullFinishTs int64, modifiersOnly bool) (interface{}, error) {
	if inFiniteOverlap(log, fullFinishTs) {
		preserve := conf.Options.IncrSyncExecutorOverlapPreserveTargetOnTypeMismatch
		if !modifiersOnly {
			return log.UpdateValueForOverlap(preserve)
		}
		if preserve && log.ObjectKey(versionMark) == int32(2) {
			return nil, fmt.Errorf("incr_sync.executor.overlap_preserve_target_on_type_mismatch requires update pipelines (MongoDB 4.2+)")
		}
	}
	// Ordinary nested updates can still use dotted modifiers before 4.2.
	// Never drop a truncation or reinterpret a literal key to force a downgrade.
	update, err := log.UpdateValue()
	if _, pipeline := update.(mongo.Pipeline); pipeline && modifiersOnly && err == nil {
		return nil, fmt.Errorf("this $v:2 diff requires an update pipeline (MongoDB 4.2+)")
	}
	return update, err
}

// On old targets a dotted $set can fail with PathNotViable instead of a
// pipeline type error. Acknowledging it would lose all sibling changes.
func allowOverlapPathError(log *oplog.PartialLog, fullFinishTs int64, modifiersOnly bool) bool {
	return utils.TimeStampToInt64(log.Timestamp) <= fullFinishTs &&
		!(modifiersOnly && inFiniteOverlap(log, fullFinishTs) && log.ObjectKey(versionMark) == int32(2))
}

func parseLastTimestamp(oplogs []*OplogRecord) int64 {
	if len(oplogs) == 0 {
		return 0
	}

	return utils.TimeStampToInt64(oplogs[len(oplogs)-1].original.partialLog.Timestamp)
}

// hasOriginalSpec checks if a commitIndexBuild/createIndexes oplog contains
// originalSpec in any of its indexes. Time-series collection indexes have
// originalSpec that maps logical field names to physical bucket field names.
func hasOriginalSpec(obj bson.D) bool {
	indexesVal := oplog.GetKey(obj, "indexes")
	if indexesVal == nil {
		return false
	}
	switch indexes := indexesVal.(type) {
	case bson.A:
		for _, idx := range indexes {
			if idxDoc, ok := idx.(bson.D); ok {
				if oplog.GetKey(idxDoc, utils.VarOplogKeyOriginalSpec) != nil {
					return true
				}
			}
		}
	case []bson.D:
		for _, idxDoc := range indexes {
			if oplog.GetKey(idxDoc, utils.VarOplogKeyOriginalSpec) != nil {
				return true
			}
		}
	}
	return false
}

// extractOriginalSpecs extracts originalSpec from each index in a commitIndexBuild oplog.
// For indexes that have originalSpec, it uses the originalSpec as the index definition;
// for indexes without originalSpec, it uses the original index spec (minus originalSpec key).
func extractOriginalSpecs(obj bson.D) bson.A {
	indexesVal := oplog.GetKey(obj, "indexes")
	var result bson.A
	var indexDocs []bson.D
	switch indexes := indexesVal.(type) {
	case bson.A:
		for _, idx := range indexes {
			if idxDoc, ok := idx.(bson.D); ok {
				indexDocs = append(indexDocs, idxDoc)
			}
		}
	case []bson.D:
		indexDocs = indexes
	}
	for _, idxDoc := range indexDocs {
		if spec := oplog.GetKey(idxDoc, utils.VarOplogKeyOriginalSpec); spec != nil {
			// Use originalSpec which has logical field names
			if specDoc, ok := spec.(bson.D); ok {
				result = append(result, specDoc)
			}
		} else {
			// No originalSpec, use the index as-is
			result = append(result, idxDoc)
		}
	}
	return result
}

// bypassDocumentValidationFor reports whether bypassDocumentValidation may be sent for
// this collection.
//
// Whether the server tolerates it on a time-series bucket namespace depends on the patch
// release. Inserting one real bucket into system.buckets.<ts collection>:
//
//	7.0.37   omitted / false / true   all accepted
//	7.0.43   omitted / false accepted, true rejected with code 2
//	         "bypassDocumentValidation is not permitted on timeseries collections"
//	8.0.4    omitted / false / true   all accepted
//	8.2.12   omitted / false / true   all accepted
//
// Honouring incr_sync.executor.bypass_document_validation there would make the same
// replay succeed or fail depending on the target's patch level, so the option is omitted
// for bucket namespaces; omitting it is accepted everywhere, and explicitly sending false
// is too, which is what the command writer's else branch already does.
//
// The prefix is matched rather than calling IsTimeSeriesCollection, which would issue a
// listCollections per write. Bucket namespaces always carry the prefix.
func bypassDocumentValidationFor(collection string) bool {
	return conf.Options.IncrSyncBypassDocumentValidation &&
		!strings.HasPrefix(collection, utils.VarSystemBucketsPrefix)
}

// applyOpsDoc renders one oplog entry as an applyOps input document.
//
// ui is deliberately left out. applyOps requires it to name the same collection
// as ns, and this is the source's uuid for a collection the target created
// independently, so forwarding it fails every replay with Location3318200
// "Namespace ... and UUID ... point to different collections". The other applyOps
// paths in this file strip it the same way, through utils.ApplyOpsFilter and
// oplog.RemoveFiled(doc, uuidMark).
//
// Only the fields an op actually carries are emitted. PartialLog.Dump is not
// usable here: it serialises every tagged field, including empty bson.Raw ones
// such as lsid and prevOpTime, which the driver rejects with "cannot marshal
// type primitive.D to a BSON Document: couldn't read length from src".
func applyOpsDoc(pLog *oplog.PartialLog) bson.D {
	doc := bson.D{
		{Key: "op", Value: pLog.Operation},
		{Key: "ns", Value: pLog.Namespace},
		{Key: "o", Value: pLog.ObjectValue()},
	}
	switch query := pLog.QueryValue().(type) {
	case bson.D:
		if len(query) > 0 {
			doc = append(doc, bson.E{Key: "o2", Value: query})
		}
	case bson.Raw:
		if len(query) > 0 {
			doc = append(doc, bson.E{Key: "o2", Value: query})
		}
	}
	if pLog.Upsert {
		doc = append(doc, bson.E{Key: "b", Value: true})
	}
	if pLog.IsTimeseries {
		doc = append(doc, bson.E{Key: "isTimeseries", Value: true})
	}
	if pLog.Gid != "" {
		doc = append(doc, bson.E{Key: "g", Value: pLog.Gid})
	}
	return doc
}

const maxApplyOpsInnerSize = 16*1024*1024 - 64*1024

func checkApplyOpsSize(pLog *oplog.PartialLog) error {
	raw, err := bson.Marshal(applyOpsDoc(pLog))
	if err != nil {
		return err
	}
	if len(raw) >= maxApplyOpsInnerSize {
		return fatalReplayf("update oplog payload too large for applyOps wrapper: %d bytes (limit %d)",
			len(raw), maxApplyOpsInnerSize)
	}
	return nil
}

// replayUpdateViaApplyOps replays an update oplog directly via applyOps command,
// preserving the original $v:2 diff format. This is used for time-series bucket
// and viewless time-series updates that contain column-store binary diffs which
// cannot be converted to standard $set/$unset operations.
func replayUpdateViaApplyOps(client *mongo.Client, pLog *oplog.PartialLog) error {
	if err := checkApplyOpsSize(pLog); err != nil {
		return err
	}
	cmd := withWriteConcern(bson.D{{Key: "applyOps", Value: []interface{}{applyOpsDoc(pLog)}}})
	err := client.Database("admin").RunCommand(context.Background(), cmd).Err()
	if err != nil {
		// applyOps surfaces either the real inner error code (DBException) or
		// UnknownError(8) (aggregated Status failures); search target mongod log
		// "applyOps error applying" for the underlying detail when masked.
		l.Logger.Errorf("applyOps replay failed on %s ts[%v] filter[%v]: %v",
			pLog.Namespace, pLog.Timestamp, pLog.QueryValue(), err)
		return classifyTargetError(err)
	}
	return nil
}
