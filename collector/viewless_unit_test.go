package collector

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	"github.com/alibaba/MongoShake/v2/collector/filter"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
)

type viewlessNoopHandler struct{}

func (viewlessNoopHandler) Handle(*oplog.PartialLog) {}

func TestViewlessUnitBatcherExitWindow(t *testing.T) {
	syncer := mockSyncer()
	oldExit := utils.IncrSentinelOptions.ExitPoint
	defer func() { utils.IncrSentinelOptions.ExitPoint = oldExit }()
	exitTs := utils.TimeToTimestamp(200)
	utils.IncrSentinelOptions.ExitPoint = int64(exitTs.T)<<32 | int64(exitTs.I)

	filterList := filter.OplogFilterChain{new(filter.AutologousFilter)}
	batcher := NewBatcher(syncer, filterList, viewlessNoopHandler{}, []*Worker{new(Worker)})
	batcher.batchGroup = make([][]*oplog.GenericOplog, 1)

	assert.True(t, batcher.inReplayTimeWindow(utils.TimeToTimestamp(150)))
	assert.True(t, batcher.inReplayTimeWindow(exitTs), "entry at exit point is in window")
	assert.False(t, batcher.inReplayTimeWindow(primitive.Timestamp{T: 200, I: 1}),
		"extra entry beyond exit point must be out of window")
	assert.False(t, batcher.inReplayTimeWindow(utils.TimeToTimestamp(250)))

	// The extra entry delivered past ExitPoint for exit judgement must be
	// filtered without triggering fatal feature checks.
	extra := &oplog.GenericOplog{Parsed: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Timestamp: utils.TimeToTimestamp(250),
		Operation: "c",
		Namespace: "admin.$cmd",
		Object:    bson.D{{Key: "upgradeDowngradeViewlessTimeseries", Value: "ts"}, {Key: "isUpgrade", Value: true}},
	}}}
	batcher.processMergeBatch([]*oplog.GenericOplog{extra})
	total := 0
	for _, g := range batcher.batchGroup {
		total += len(g)
	}
	assert.Equal(t, 0, total, "out-of-window upgrade entry must be filtered, not crash")
}

func TestViewlessUnitBatcherVectoredApplyOps(t *testing.T) {
	syncer := mockSyncer()
	const baseT, baseI = 100, 5
	baseTs := primitive.Timestamp{T: baseT, I: baseI}
	filterList := filter.OplogFilterChain{new(filter.AutologousFilter)}
	batcher := NewBatcher(syncer, filterList, viewlessNoopHandler{}, []*Worker{new(Worker), new(Worker), new(Worker)})
	batcher.batchGroup = make([][]*oplog.GenericOplog, 3)

	multiOpType := 1
	outer := &oplog.GenericOplog{Parsed: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Timestamp:   baseTs,
		Operation:   "c",
		Namespace:   "admin.$cmd",
		MultiOpType: &multiOpType,
		Object: bson.D{{Key: "applyOps", Value: bson.A{
			bson.D{{Key: "op", Value: "i"}, {Key: "ns", Value: "a.b"}, {Key: "o", Value: bson.D{{Key: "_id", Value: 1}}}},
			bson.D{{Key: "op", Value: "i"}, {Key: "ns", Value: "a.b"}, {Key: "o", Value: bson.D{{Key: "_id", Value: 2}}}},
			bson.D{{Key: "op", Value: "i"}, {Key: "ns", Value: "a.b"}, {Key: "o", Value: bson.D{{Key: "_id", Value: 3}}}},
		}}},
	}}}
	batcher.processMergeBatch([]*oplog.GenericOplog{outer})
	total := 0
	idByTs := map[primitive.Timestamp]int{}
	for _, g := range batcher.batchGroup {
		for _, op := range g {
			total++
			assert.Greater(t, op.Parsed.RawSize, 0, "unpacked inner op must carry RawSize")
			idByTs[op.Parsed.Timestamp]++
		}
	}
	assert.Equal(t, 3, total, "all inner ops of vectored applyOps must be replayed")
	assert.Equal(t, 2, idByTs[primitive.Timestamp{T: baseT, I: baseI - 1}])
	assert.Equal(t, 1, idByTs[baseTs])
}

func TestViewlessUnitBatcherRealtimeWindow(t *testing.T) {
	syncer := mockSyncer()
	syncer.fullSyncFinishPosition = primitive.Timestamp{}
	oldExit := utils.IncrSentinelOptions.ExitPoint
	defer func() { utils.IncrSentinelOptions.ExitPoint = oldExit }()
	utils.IncrSentinelOptions.ExitPoint = -1

	filterList := filter.OplogFilterChain{new(filter.AutologousFilter), new(filter.NoopFilter)}
	batcher := NewBatcher(syncer, filterList, viewlessNoopHandler{}, []*Worker{new(Worker)})
	assert.True(t, batcher.inReplayTimeWindow(utils.TimeToTimestamp(150)),
		"realtime syncer without exit point must be unbounded")
	assert.True(t, batcher.inReplayTimeWindow(primitive.Timestamp{T: 1, I: 1}))

	exitTs := primitive.Timestamp{T: 200, I: 0}
	utils.IncrSentinelOptions.ExitPoint = int64(exitTs.T)<<32 | int64(exitTs.I)
	assert.True(t, batcher.inReplayTimeWindow(exitTs), "entry at exit point is in window")
	assert.False(t, batcher.inReplayTimeWindow(primitive.Timestamp{T: 200, I: 1}),
		"extra entry beyond realtime sentinel exit point must be out of window")
	assert.False(t, batcher.inReplayTimeWindow(primitive.Timestamp{T: 201, I: 0}))
}

func TestViewlessUnitBatcherTxnBarrierInnerOps(t *testing.T) {
	syncer := mockSyncer()
	const baseT, baseI = 100, 5
	baseTs := primitive.Timestamp{T: baseT, I: baseI}
	filterList := filter.OplogFilterChain{new(filter.AutologousFilter)}
	batcher := NewBatcher(syncer, filterList, viewlessNoopHandler{}, []*Worker{new(Worker)})
	batcher.batchGroup = make([][]*oplog.GenericOplog, 1)
	innerTs := primitive.Timestamp{T: baseT, I: baseI - 1}
	batcher.barrierOplogs = []*oplog.GenericOplog{
		{Parsed: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Timestamp: innerTs, Operation: "i", Namespace: "a.b"}}},
		{Parsed: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Timestamp: innerTs, Operation: "i", Namespace: "a.b"}}},
		{Parsed: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Timestamp: baseTs, Operation: "i", Namespace: "a.b"}}},
	}
	batcher.barrierTxnTs = baseTs
	batcher.barrierHasTxnTs = true
	batches, barrier, _, _ := batcher.BatchMore()
	total := 0
	for _, g := range batches {
		total += len(g)
	}
	assert.True(t, barrier)
	assert.Equal(t, 3, total, "all txn barrier inner ops must be kept")
	assert.False(t, batcher.barrierHasTxnTs)
}

func TestViewlessUnitBatcherRealtimeExitDrop(t *testing.T) {
	syncer := mockSyncer()
	oldExit := utils.IncrSentinelOptions.ExitPoint
	defer func() { utils.IncrSentinelOptions.ExitPoint = oldExit }()
	ts199 := utils.TimeToTimestamp(199)
	ts200 := utils.TimeToTimestamp(200)
	ts201 := utils.TimeToTimestamp(201)
	utils.IncrSentinelOptions.ExitPoint = int64(ts200.T)<<32 | int64(ts200.I)

	filterList := filter.OplogFilterChain{new(filter.AutologousFilter)}
	batcher := NewBatcher(syncer, filterList, viewlessNoopHandler{}, []*Worker{new(Worker)})
	batcher.batchGroup = make([][]*oplog.GenericOplog, 1)
	multiOpType2 := 2
	batcher.utBatchesDelay.flag = true
	batcher.utBatchesDelay.injectBatch = []*oplog.GenericOplog{
		{Parsed: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Timestamp: ts199, Operation: "i", Namespace: "a.b"}}},
		{Parsed: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{Timestamp: ts200, Operation: "i", Namespace: "a.b"}}},
		{Parsed: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
			Timestamp: ts201, Operation: "c", Namespace: "admin.$cmd", MultiOpType: &multiOpType2,
			Object: bson.D{{Key: "applyOps", Value: bson.A{
				bson.D{{Key: "op", Value: "i"}, {Key: "ns", Value: "a.b"}, {Key: "o", Value: bson.D{{Key: "_id", Value: 99}}}},
			}}},
		}}},
	}
	batches, _, _, exit := batcher.BatchMore()
	total := 0
	var seen []primitive.Timestamp
	for _, g := range batches {
		for _, op := range g {
			total++
			seen = append(seen, op.Parsed.Timestamp)
		}
	}
	assert.True(t, exit)
	assert.Equal(t, 2, total, "out-of-exit-point entry must not reach batchGroup/worker")
	assert.Equal(t, []primitive.Timestamp{ts199, ts200}, seen)
}

func TestViewlessUnitBatcherFatalFeatures(t *testing.T) {
	syncer := mockSyncer()
	filterList := filter.OplogFilterChain{new(filter.AutologousFilter)}
	batcher := NewBatcher(syncer, filterList, viewlessNoopHandler{}, []*Worker{new(Worker)})
	batcher.batchGroup = make([][]*oplog.GenericOplog, 1)
	multiOpType2 := 2
	multi := &oplog.GenericOplog{Parsed: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Timestamp: utils.TimeToTimestamp(150), Operation: "c", Namespace: "admin.$cmd",
		MultiOpType: &multiOpType2,
		Object: bson.D{{Key: "applyOps", Value: bson.A{
			bson.D{{Key: "op", Value: "i"}, {Key: "ns", Value: "a.b"}, {Key: "o", Value: bson.D{{Key: "_id", Value: 1}}}},
		}}},
	}}}
	assert.Panics(t, func() {
		batcher.processMergeBatch([]*oplog.GenericOplog{multi})
	}, "multiOpType=2 inside replay window must be fatal")

	upgrade := &oplog.GenericOplog{Parsed: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Timestamp: utils.TimeToTimestamp(151), Operation: "c", Namespace: "admin.$cmd",
		Object: bson.D{{Key: "upgradeDowngradeViewlessTimeseries", Value: "ts"}, {Key: "isUpgrade", Value: true}},
	}}}
	assert.Panics(t, func() {
		batcher.processMergeBatch([]*oplog.GenericOplog{upgrade})
	}, "upgradeDowngradeViewlessTimeseries inside replay window must be fatal")
}

func TestViewlessUnitBatcherExitWindowFullSyncAlignment(t *testing.T) {
	syncer := mockSyncer()
	syncer.fullSyncFinishPosition = utils.TimeToTimestamp(300)
	oldExit := utils.IncrSentinelOptions.ExitPoint
	defer func() { utils.IncrSentinelOptions.ExitPoint = oldExit }()
	exitTs := utils.TimeToTimestamp(200)
	utils.IncrSentinelOptions.ExitPoint = int64(exitTs.T)<<32 | int64(exitTs.I)
	filterList := filter.OplogFilterChain{new(filter.AutologousFilter)}
	batcher := NewBatcher(syncer, filterList, viewlessNoopHandler{}, []*Worker{new(Worker)})
	assert.True(t, batcher.inReplayTimeWindow(utils.TimeToTimestamp(250)),
		"entries inside full-sync overlap window must not be dropped by exitPoint")
	assert.False(t, batcher.inReplayTimeWindow(utils.TimeToTimestamp(301)))
}

func TestViewlessUnitApplyOpsUnpackPreservesViewlessRequirement(t *testing.T) {
	syncer := mockSyncer()
	filterList := filter.OplogFilterChain{new(filter.AutologousFilter)}
	batcher := NewBatcher(syncer, filterList, viewlessNoopHandler{}, []*Worker{new(Worker)})
	batcher.batchGroup = make([][]*oplog.GenericOplog, 1)

	outer := &oplog.GenericOplog{Parsed: &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Timestamp:    primitive.Timestamp{T: 1793302669, I: 1},
		Operation:    "c",
		Namespace:    "admin.$cmd",
		IsTimeseries: true,
		Object: bson.D{{Key: "applyOps", Value: bson.A{bson.D{
			{Key: "op", Value: "i"},
			{Key: "ns", Value: "db.ts"},
			{Key: "o", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		}}}},
	}}}
	require.Equal(t, -1, batcher.processMergeBatch([]*oplog.GenericOplog{outer}))
	require.Len(t, batcher.batchGroup[0], 1)
	inner := batcher.batchGroup[0][0].Parsed
	assert.False(t, inner.IsTimeseries, "inner op must not be blindly marked as timeseries")
	assert.True(t, inner.RequiresViewlessTarget, "outer viewless requirement must survive unpacking")
}

func TestViewlessUnitTxnUnpackPreservesViewlessRequirement(t *testing.T) {
	batcher := newFilteredTxnBatcher(t, "none")
	inner := bson.D{
		{Key: "op", Value: "i"},
		{Key: "ns", Value: "db.ts"},
		{Key: "o", Value: bson.D{{Key: "_id", Value: int32(1)}}},
	}
	partial := filteredTxnEntry(t, 30, 0, 777, bson.D{
		{Key: "applyOps", Value: bson.A{inner}},
		{Key: "partialTxn", Value: true},
	})
	partial.Parsed.IsTimeseries = true
	require.Equal(t, -1, batcher.processMergeBatch([]*oplog.GenericOplog{partial}))

	commit := filteredTxnEntry(t, 36, 30, 777, bson.D{{Key: "commitTransaction", Value: 1}})
	require.Equal(t, 0, batcher.processMergeBatch([]*oplog.GenericOplog{commit}))
	require.Len(t, batcher.barrierOplogs, 1)
	got := batcher.barrierOplogs[0].Parsed
	assert.False(t, got.IsTimeseries, "transaction-inner op must not be blindly marked as timeseries")
	assert.True(t, got.RequiresViewlessTarget, "outer transaction viewless requirement must survive unpacking")
}
