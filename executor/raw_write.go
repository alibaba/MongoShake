package executor

import (
	"context"
	"fmt"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"

	utils "github.com/alibaba/MongoShake/v2/common"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

func buildRawInsertCommand(coll string, docs []bson.D, ordered bool) bson.D {
	arr := make(bson.A, 0, len(docs))
	for _, d := range docs {
		arr = append(arr, d)
	}
	return bson.D{
		{Key: "insert", Value: coll},
		{Key: "documents", Value: arr},
		{Key: "ordered", Value: ordered},
		{Key: "rawData", Value: true},
	}
}

func buildRawDeleteCommand(coll string, docs []bson.D, ordered bool) bson.D {
	deletes := make(bson.A, 0, len(docs))
	for _, d := range docs {
		deletes = append(deletes, bson.D{{Key: "q", Value: d}, {Key: "limit", Value: int32(1)}})
	}
	return bson.D{
		{Key: "delete", Value: coll},
		{Key: "deletes", Value: deletes},
		{Key: "ordered", Value: ordered},
		{Key: "rawData", Value: true},
	}
}

func buildRawFindCommand(coll string, filter bson.D) bson.D {
	return bson.D{
		{Key: "find", Value: coll},
		{Key: "filter", Value: filter},
		{Key: "limit", Value: int32(1)},
		{Key: "singleBatch", Value: true},
		{Key: "rawData", Value: true},
	}
}

func buildRawUpdateCommand(coll string, filter bson.D, update bson.D, upsert bool) bson.D {
	updates := bson.A{
		bson.D{
			{Key: "q", Value: filter},
			{Key: "u", Value: update},
			{Key: "upsert", Value: upsert},
			{Key: "multi", Value: false},
		},
	}
	return bson.D{
		{Key: "update", Value: coll},
		{Key: "updates", Value: updates},
		{Key: "ordered", Value: true},
		{Key: "rawData", Value: true},
	}
}

func buildRawCreateIndexesCommand(coll string, indexes []bson.D) bson.D {
	arr := make(bson.A, 0, len(indexes))
	for _, idx := range indexes {
		arr = append(arr, idx)
	}
	return bson.D{
		{Key: "createIndexes", Value: coll},
		{Key: "indexes", Value: arr},
		{Key: "rawData", Value: true},
	}
}

func runRawWriteCommandResult(conn *utils.MongoCommunityConn, db string, cmd bson.D,
	ctxDesc string, metadata ...bson.E) (bson.Raw, error) {
	full := withWriteConcern(withCommandMetadata(cmd, metadata...))
	raw, err := conn.Client.Database(db).RunCommand(context.Background(), full).DecodeBytes()
	if err != nil {
		l.Logger.Warnf("rawData command failed on %s.%s (%s): %v", db, cmd[0].Key, ctxDesc, err)
		return nil, classifyTargetError(err)
	}
	return raw, nil
}

func runRawWriteCommand(conn *utils.MongoCommunityConn, db string, cmd bson.D,
	ctxDesc string, metadata ...bson.E) error {
	_, err := runRawWriteCommandResult(conn, db, cmd, ctxDesc, metadata...)
	return err
}

const rawInsertMaxCommandBytes = OplogsMaxGroupSize

type rawInsertBatch struct {
	start int
	docs  []bson.D
}

// splitRawInsertBatches splits docs so each inline rawData insert command stays
// under the byte budget computed from the actual per-document BSON size.
func splitRawInsertBatches(coll string, docs []bson.D, ordered bool, maxBytes int,
	metadata ...bson.E) []rawInsertBatch {
	if len(docs) == 0 {
		return nil
	}
	baseCmd := withWriteConcern(withCommandMetadata(buildRawInsertCommand(coll, nil, ordered), metadata...))
	baseRaw, err := bson.Marshal(baseCmd)
	baseSize := 512
	if err == nil {
		baseSize = len(baseRaw) + 64
	}
	var batches []rawInsertBatch
	start := 0
	used := baseSize
	for i, doc := range docs {
		docSize := 0
		if raw, mErr := bson.Marshal(doc); mErr == nil {
			docSize = len(raw)
		}
		add := docSize + 16
		if i > start && maxBytes > 0 && used+add > maxBytes {
			batches = append(batches, rawInsertBatch{start: start, docs: docs[start:i]})
			start = i
			used = baseSize
		}
		used += add
	}
	batches = append(batches, rawInsertBatch{start: start, docs: docs[start:]})
	return batches
}

func writeConcernErrorOf(err error) (*mongo.WriteConcernError, bool) {
	if err == nil {
		return nil, true
	}
	wc, ok := err.(*mongo.WriteConcernError)
	if !ok {
		if wcVal, okVal := err.(mongo.WriteConcernError); okVal {
			return &wcVal, true
		}
		return nil, false
	}
	return wc, true
}

type rawInsertBatchRunner func(batch rawInsertBatch) error

// runRawInsertBatches executes split raw insert batches with original-index
// error remapping. A write-concern failure stops immediately so a later batch
// error can never mask it (otherwise --skipFailure could acknowledge the group).
func runRawInsertBatches(coll string, docs []bson.D, ordered bool, maxBytes int,
	run rawInsertBatchRunner) error {
	batches := splitRawInsertBatches(coll, docs, ordered, maxBytes)
	if len(batches) <= 1 {
		return run(rawInsertBatch{start: 0, docs: docs})
	}
	var allWriteErrs mongo.WriteErrors
	for _, batch := range batches {
		err := run(batch)
		if err == nil {
			continue
		}
		if isFatalError(err) {
			return err
		}
		writeErrors, batchWC, ok := utils.InspectWriteError(err)
		if !ok || (len(writeErrors) == 0 && batchWC == nil) {
			return err
		}
		for _, we := range writeErrors {
			we.Index += batch.start
			allWriteErrs = append(allWriteErrs, we)
		}
		if batchWC != nil {
			w, ok := writeConcernErrorOf(batchWC)
			if !ok {
				return err
			}
			return mongo.WriteException{WriteErrors: allWriteErrs, WriteConcernError: w}
		}
		if ordered {
			break
		}
	}
	if len(allWriteErrs) == 0 {
		return nil
	}
	return mongo.WriteException{WriteErrors: allWriteErrs}
}

func rawInsertDocs(conn *utils.MongoCommunityConn, db, coll string, docs []bson.D, ordered bool,
	metadata ...bson.E) error {
	return runRawInsertBatches(coll, docs, ordered, rawInsertMaxCommandBytes, func(batch rawInsertBatch) error {
		return runRawWriteCommand(conn, db, buildRawInsertCommand(coll, batch.docs, ordered),
			fmt.Sprintf("insert %d docs (offset %d)", len(batch.docs), batch.start), metadata...)
	})
}

func rawDeleteDocs(conn *utils.MongoCommunityConn, db, coll string, docs []bson.D, ordered bool,
	metadata ...bson.E) error {
	return runRawWriteCommand(conn, db, buildRawDeleteCommand(coll, docs, ordered),
		fmt.Sprintf("delete %d docs", len(docs)), metadata...)
}

func rawUpdateReplacement(conn *utils.MongoCommunityConn, db, coll string,
	filter, replacement bson.D, upsert bool, metadata ...bson.E) error {
	raw, err := runRawWriteCommandResult(conn, db,
		buildRawUpdateCommand(coll, filter, replacement, upsert), "replacement", metadata...)
	if err != nil {
		return err
	}
	if !upsert {
		var result struct {
			N *int64 `bson:"n"`
		}
		if err := bson.Unmarshal(raw, &result); err != nil {
			return fmt.Errorf("decode rawData replacement result on %s.%s: %w", db, coll, err)
		}
		if result.N != nil && *result.N == 0 {
			return fatalReplayf("viewless replacement matched 0 documents on %s.%s", db, coll)
		}
	}
	return nil
}

func rawCreateIndexes(conn *utils.MongoCommunityConn, db, coll string, indexes []bson.D,
	metadata ...bson.E) error {
	return runRawWriteCommand(conn, db, buildRawCreateIndexesCommand(coll, indexes), "createIndexes", metadata...)
}

func rawFindOne(conn *utils.MongoCommunityConn, db, coll string, filter bson.D) (bson.D, bool, error) {
	res, err := conn.Client.Database(db).RunCommand(context.Background(), buildRawFindCommand(coll, filter)).DecodeBytes()
	if err != nil {
		return nil, false, classifyTargetError(err)
	}
	curVal, err := res.LookupErr("cursor")
	if err != nil {
		return nil, false, fmt.Errorf("rawData find response missing cursor: %v", err)
	}
	cur, ok := curVal.DocumentOK()
	if !ok {
		return nil, false, fmt.Errorf("rawData find cursor is not a document")
	}
	batchVal, err := cur.LookupErr("firstBatch")
	if err != nil {
		return nil, false, fmt.Errorf("rawData find cursor missing firstBatch: %v", err)
	}
	arr, ok := batchVal.ArrayOK()
	if !ok {
		return nil, false, fmt.Errorf("rawData find firstBatch is not an array")
	}
	vals, err := arr.Values()
	if err != nil {
		return nil, false, err
	}
	if len(vals) == 0 {
		return nil, false, nil
	}
	rawDoc, ok := vals[0].DocumentOK()
	if !ok {
		return nil, false, fmt.Errorf("rawData find result is not a document")
	}
	var out bson.D
	if err := bson.Unmarshal(rawDoc, &out); err != nil {
		return nil, false, err
	}
	return out, true, nil
}
