package executor

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/integration/mtest"

	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
)

func TestBulkUpdateOverlapWindow(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	for _, tc := range []struct {
		name      string
		finish    uint32
		applyOps  bool
		concern   bool
		wantRetry bool
		noUpsert  bool
		unmatched bool
	}{
		{name: "failed update at full sync end", finish: 2, wantRetry: true},
		{name: "failed update after full sync end", finish: 1},
		{name: "no full sync window"},
		{name: "write concern error", finish: 3, concern: true},
		{name: "model index after applyOps", finish: 2, applyOps: true, wantRetry: true},
		{name: "model index after applyOps outside window", finish: 1, applyOps: true},
		{name: "matched tail without upsert", finish: 2, wantRetry: true, noUpsert: true},
		{name: "unmatched tail without upsert", finish: 2, wantRetry: true, noUpsert: true, unmatched: true},
	} {
		mt.Run(tc.name, func(mt *mtest.T) {
			collection := "coll"
			if tc.applyOps {
				collection = "system.buckets.coll"
			}
			record := func(id int32, increment uint32, update bson.D) *OplogRecord {
				return &OplogRecord{original: &PartialLogWithCallback{partialLog: &oplog.PartialLog{
					ParsedLog: oplog.ParsedLog{
						Operation: "u",
						Namespace: "target." + collection,
						Timestamp: primitive.Timestamp{T: 100, I: increment},
						Object:    update,
						Query:     bson.D{{Key: "_id", Value: id}},
					},
				}}}
			}
			set := bson.D{{Key: "$set", Value: bson.D{{Key: "status.4.state", Value: 1}}}}
			records := []*OplogRecord{record(1, 1, set), record(2, 2, set), record(3, 3, set)}
			if tc.applyOps {
				binary := primitive.Binary{Subtype: 7, Data: []byte{1, 2}}
				column := bson.D{{Key: "b", Value: binary}}
				diff := bson.D{{Key: "sdata", Value: column}}
				columnUpdate := bson.D{{Key: "$v", Value: int32(2)}, {Key: "diff", Value: diff}}
				records = append([]*OplogRecord{record(0, 1, columnUpdate)}, records...)
				mt.AddMockResponses(mtest.CreateSuccessResponse())
			}

			response := mtest.CreateWriteErrorsResponse(mtest.WriteError{
				Index: 1, Code: 28, Message: "Cannot create field 'state' in element [4: null]",
			})
			if tc.concern {
				response = append(response, bson.E{Key: "writeConcernError", Value: bson.D{
					{Key: "code", Value: 64}, {Key: "errmsg", Value: "durability not confirmed"},
				}})
			}
			mt.AddMockResponses(response)
			if tc.wantRetry {
				matched := 1
				if tc.unmatched {
					matched = 0
				}
				mt.AddMockResponses(mtest.CreateSuccessResponse(bson.E{Key: "n", Value: matched}))
			}

			writer := &BulkWriter{conn: &utils.MongoCommunityConn{Client: mt.Client}}
			if tc.finish != 0 {
				writer.fullFinishTs = utils.TimeStampToInt64(primitive.Timestamp{T: 100, I: tc.finish})
			}
			err := writer.doUpdate("target", collection, bson.E{}, records, !tc.noUpsert)
			events := mt.GetAllStartedEvents()
			if tc.applyOps {
				require.NotEmpty(mt, events)
				require.Equal(mt, "applyOps", events[0].CommandName)
				events = events[1:]
			}
			if !tc.wantRetry {
				var bulkErr mongo.BulkWriteException
				require.ErrorAs(mt, err, &bulkErr)
				require.True(mt, bulkErr.HasErrorCode(28))
				if tc.concern {
					require.NotNil(mt, bulkErr.WriteConcernError)
				}
				require.Len(mt, events, 1)
				return
			}
			if tc.unmatched {
				require.Error(mt, err)
				require.Contains(mt, err.Error(), "MatchedCount:0")
			} else {
				require.NoError(mt, err)
			}
			require.Len(mt, events, 2)
			require.Equal(mt, "update", events[1].CommandName)
			updates, err := events[1].Command.Lookup("updates").Array().Values()
			require.NoError(mt, err)
			require.Len(mt, updates, 1)
			require.Equal(mt, int32(3), updates[0].Document().Lookup("q", "_id").Int32())
			if tc.noUpsert {
				upsert := updates[0].Document().Lookup("upsert")
				require.True(mt, upsert.Type == 0 || !upsert.Boolean())
			} else {
				require.True(mt, updates[0].Document().Lookup("upsert").Boolean())
			}
		})
	}
}

// The guarded expression handles the known overlap before the write. A
// remaining server error still fails the batch, including the same code.
func TestV2ArrayOverlapPropagatesWriteErrors(t *testing.T) {
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))
	for _, mode := range []string{"bulk", "single", "command", "command mixed"} {
		for _, failure := range []mtest.WriteError{
			{Code: 40400, Message: "$mergeObjects requires object inputs, but input 0 is of type int"},
			{Code: 28724, Message: "First argument to $slice must be an array, but is of type: int"},
		} {
			mt.Run(mode+"/"+strconv.Itoa(int(failure.Code)), func(mt *mtest.T) {
				var update bson.D
				require.NoError(mt, bson.UnmarshalExtJSON([]byte(`{"$v":2,"diff":{"sa":{"a":true,"l":5},"sobj":{"u":{"k":1}}}}`), false, &update))
				record := &OplogRecord{original: &PartialLogWithCallback{partialLog: &oplog.PartialLog{
					ParsedLog: oplog.ParsedLog{
						Operation: "u", Namespace: "target.coll", Timestamp: overlapInWindowTs(),
						Query: bson.D{{Key: "_id", Value: 1}}, Object: update,
					},
				}}}
				conn := &utils.MongoCommunityConn{Client: mt.Client}
				finish := utils.TimeStampToInt64(overlapWindowTs)
				writer := NewDbWriter(conn, bson.E{}, mode == "bulk", finish)
				records := []*OplogRecord{record}
				failures := []mtest.WriteError{failure}
				if mode == "command" || mode == "command mixed" {
					writer = &CommandWriter{conn: conn, fullFinishTs: finish}
				}
				if mode == "command mixed" {
					records = append(records, record)
					failures = append(failures, mtest.WriteError{Index: 1, Code: 28, Message: "PathNotViable"})
				}
				mt.AddMockResponses(mtest.CreateWriteErrorsResponse(failures...))
				err := writer.doUpdate("target", "coll", bson.E{}, records, true)
				var serverErr mongo.ServerError
				require.ErrorAs(mt, err, &serverErr)
				require.True(mt, serverErr.HasErrorCode(int(failure.Code)))
				require.Len(mt, mt.GetAllStartedEvents(), 1)
			})
		}
	}
}
