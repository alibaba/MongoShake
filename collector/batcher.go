package collector

import (
	"sync"
	"time"

	nimo "github.com/gugemichael/nimo4go"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	"github.com/alibaba/MongoShake/v2/collector/filter"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

const (
	noopInterval = 10 // seconds
)

var (
	moveChunkFilter filter.MigrateFilter
	ddlFilter       filter.DDLFilter
	fakeOplog       = &oplog.GenericOplog{
		Raw: nil,
		Parsed: &oplog.PartialLog{ // initial fake oplog only used in comparison
			ParsedLog: oplog.ParsedLog{
				// fake timestamp that doesn't appear in reality, must be the smallest ts for compare in SetLastLog
				Timestamp: primitive.Timestamp{T: 0, I: 0},
				Operation: "meaningless operation",
			},
		},
	}
	emptyPrevRaw = bson.Raw{
		28, 0, 0, 0, 17, 116, 115, 0, 0, 0, 0, 0, 0, 0, 0, 0,
		18, 116, 0, 255, 255, 255, 255, 255, 255, 255, 255, 0,
	}
)

func getTargetDelay() int64 {
	if utils.IncrSentinelOptions.TargetDelay < 0 {
		return conf.Options.IncrSyncTargetDelay
	} else {
		return utils.IncrSentinelOptions.TargetDelay
	}
}

func getExitPoint() primitive.Timestamp {
	if utils.IncrSentinelOptions.ExitPoint <= 0 {
		return primitive.Timestamp{}
	}

	// change to timestamp
	return utils.Int64ToTimestamp(utils.IncrSentinelOptions.ExitPoint)
}

// incrOrderingGuarantee reports whether the DDL/DML ordering guarantee is in force: a direct
// tunnel, which applies oplogs itself, plus incr_sync.barrier.ordering_enable.
func incrOrderingGuarantee() bool {
	return conf.Options.Tunnel == utils.VarTunnelDirect &&
		conf.Options.IncrSyncBarrierOrderingEnable
}

// Batcher is used to batch oplog before sending in order to improve performance.
type Batcher struct {
	// related oplog syncer. not owned
	syncer *OplogSyncer

	// filter functionality by gid
	filterList filter.OplogFilterChain
	// oplog handler
	handler OplogHandler

	// current queue cursor
	nextQueue uint64
	// related tunnel workerGroup. not owned
	workerGroup []*Worker

	// the last oplog in the batch
	lastOplog *oplog.GenericOplog
	// the last filtered oplog in the batch
	lastFilterOplog *oplog.PartialLog

	// remainLogs store the logs that split by barrier and haven't been consumed yet.
	remainLogs []*oplog.GenericOplog

	// batchMore inner usage
	batchGroup [][]*oplog.GenericOplog
	// Oplogs that need to be performed separately, like DDL(only one oplogs)、Transaction(some oplogs)
	barrierOplogs []*oplog.GenericOplog
	// outer transaction timestamp used to filter barrier inner ops
	barrierTxnTs    primitive.Timestamp
	barrierHasTxnTs bool

	// transaction buffer
	txnBuffer *oplog.TxnBuffer

	// txnPins holds, for every transaction whose data is not yet acked by
	// workers, the packed timestamp of its first buffered oplog entry. The
	// persisted checkpoint must stay below the oldest pin: the buffered
	// entries only live in memory, so a restart must be able to re-fetch
	// them from the source oplog.
	txnPinsMu sync.Mutex
	txnPins   map[oplog.TxnID]*txnPin

	// for ut only
	utBatchesDelay struct {
		flag        bool                  // ut enable?
		injectBatch []*oplog.GenericOplog // input batched oplog
		delay       int                   // the delay times
	}
}

func NewBatcher(syncer *OplogSyncer, filterList filter.OplogFilterChain,
	handler OplogHandler, workerGroup []*Worker) *Batcher {
	return &Batcher{
		syncer:          syncer,
		filterList:      filterList,
		handler:         handler,
		workerGroup:     workerGroup,
		lastOplog:       fakeOplog,
		lastFilterOplog: fakeOplog.Parsed,
		txnBuffer:       oplog.NewBuffer(),
		txnPins:         make(map[oplog.TxnID]*txnPin),
	}
}

// txnPin tracks the crash-safety window of one buffered transaction.
type txnPin struct {
	startTs   int64 // packed ts of the first buffered entry
	releaseTs int64 // 0 while buffering; commit ts once inner ops are handed over
}

func (batcher *Batcher) pinTxn(id oplog.TxnID, startTs int64) {
	batcher.txnPinsMu.Lock()
	defer batcher.txnPinsMu.Unlock()
	if _, ok := batcher.txnPins[id]; !ok {
		batcher.txnPins[id] = &txnPin{startTs: startTs}
	}
}

func (batcher *Batcher) unpinTxn(id oplog.TxnID) {
	batcher.txnPinsMu.Lock()
	defer batcher.txnPinsMu.Unlock()
	delete(batcher.txnPins, id)
}

// stageTxnPinRelease marks that the transaction's inner ops (whose largest
// timestamp is releaseTs) have been handed over for dispatch. The pin is
// dropped once worker acks reach releaseTs.
func (batcher *Batcher) stageTxnPinRelease(id oplog.TxnID, releaseTs int64) {
	batcher.txnPinsMu.Lock()
	defer batcher.txnPinsMu.Unlock()
	if pin, ok := batcher.txnPins[id]; ok {
		pin.releaseTs = releaseTs
	}
}

// OldestUnackedTxnPinTs releases every pin whose inner ops are fully acked
// (ackedTs >= releaseTs) and returns the packed start timestamp of the oldest
// remaining pinned transaction, or 0 when nothing is pinned.
func (batcher *Batcher) OldestUnackedTxnPinTs(ackedTs int64) int64 {
	batcher.txnPinsMu.Lock()
	defer batcher.txnPinsMu.Unlock()
	var oldest int64
	for id, pin := range batcher.txnPins {
		if pin.releaseTs > 0 && ackedTs >= pin.releaseTs {
			delete(batcher.txnPins, id)
			continue
		}
		if oldest == 0 || pin.startTs < oldest {
			oldest = pin.startTs
		}
	}
	return oldest
}

func (batcher *Batcher) Fini() {
	_ = batcher.txnBuffer.Stop()
}

/*
 * return the last oplog, if the current batch is empty(first oplog in this batch is ddl),
 * just return the last oplog in the previous batch.
 * if just start, this is nil.
 */
func (batcher *Batcher) getLastOplog() (*oplog.PartialLog, *oplog.PartialLog) {
	return batcher.lastOplog.Parsed, batcher.lastFilterOplog
}

func (batcher *Batcher) filter(log *oplog.PartialLog) bool {
	// filter oplog such like Noop or Gid-filtered
	if batcher.filterList.IterateFilter(log) {
		l.Logger.Debugf("%s oplog is filtered. %v", batcher.syncer, log)
		batcher.syncer.replMetric.AddFilter(1)
		return true
	}

	if moveChunkFilter.Filter(log) {
		l.Logger.Criticalf("shake exit, must close balancer in sharding + oplog")
		l.Logger.Panicf("move chunk oplog found, must close balancer in sharding + oplog [%v]", log)
		return false
	}

	// DDL is disabled when timestamp <= fullSyncFinishPosition
	// v2.4.10: do not crash when "fetch_method" == "change_stream"
	if ddlFilter.Filter(log) &&
		primitive.CompareTimestamp(log.Timestamp, batcher.syncer.fullSyncFinishPosition) <= 0 &&
		conf.Options.IncrSyncMongoFetchMethod == utils.VarIncrSyncMongoFetchMethodOplog {
		l.Logger.Panicf("%s ddl oplog found[%v] when oplog timestamp[%v] less than fullSyncFinishPosition[%v]",
			batcher.syncer, log, log.Timestamp,
			batcher.syncer.fullSyncFinishPosition)
		return false
	}
	return false
}

func (batcher *Batcher) dispatchBatches(batchGroup [][]*oplog.GenericOplog) (work bool) {
	for i, batch := range batchGroup {
		// we still push logs even if length is zero. so without length check
		if batch != nil {
			work = true
			batcher.workerGroup[i].AllAcked(false)
		}
		batcher.workerGroup[i].Offer(batch)
	}
	return
}

// allTransferred reports whether every worker has applied all offered batches.
// A barrier requires this so preceding DML is applied before DDL, even when
// batches share a timestamp (#1051).
func (batcher *Batcher) allTransferred() bool {
	for _, worker := range batcher.workerGroup {
		if !worker.Idle() {
			return false
		}
	}
	return true
}

// get a batch
func (batcher *Batcher) getBatch() []*oplog.GenericOplog {
	syncer := batcher.syncer
	var mergeBatch []*oplog.GenericOplog
	if len(batcher.remainLogs) == 0 {
		// remainLogs is empty.
		queueIndex := batcher.currentQueue()
		select {
		case mergeBatch = <-syncer.logsQueue[queueIndex]:
			syncer.updateLogsQueueMetric(int(queueIndex))
			break
		case <-time.After(noopInterval * time.Second):
			// return nil if timeout
			return nil
		}

		// move to next available logs queue
		batcher.moveToNextQueue()
		for len(mergeBatch) < conf.Options.IncrSyncAdaptiveBatchingMaxSize &&
			len(syncer.logsQueue[batcher.currentQueue()]) > 0 {
			// there has more pushed oplogs in next logs queue (read can't to be blocked)
			// Hence, we fetch them by the way. and merge together
			queueIndex := batcher.nextQueue
			mergeBatch = append(mergeBatch, <-syncer.logsQueue[queueIndex]...)
			syncer.updateLogsQueueMetric(int(queueIndex))
			batcher.moveToNextQueue()
		}
	} else {
		// remainLogs isn't empty
		mergeBatch = batcher.remainLogs
		// we can't use "batcher.remainLogs = batcher.remainLogs[:0]" here
		batcher.remainLogs = make([]*oplog.GenericOplog, 0)
	}

	nimo.AssertTrue(len(mergeBatch) != 0, "logs queue batch logs has zero length")

	return mergeBatch
}

/*
 * if delay > 0, this function wait till delay timeout.
 * However, if the mergeBatch contain may oplogs, the delay time will depend on the first
 * oplog timestamp. So, if the time span of the included batched oplog is too large, the
 * delay time is inaccurate.
 * the second return value marks if we should exit.
 */
func (batcher *Batcher) getBatchWithDelay() ([]*oplog.GenericOplog, bool) {
	var mergeBatch []*oplog.GenericOplog
	if !batcher.utBatchesDelay.flag {
		mergeBatch = batcher.getBatch()
	} else { // for ut only
		mergeBatch = batcher.utBatchesDelay.injectBatch
	}
	if mergeBatch == nil {
		return mergeBatch, false
	}

	// judge should exit
	exitPoint := getExitPoint()
	lastOplog := mergeBatch[len(mergeBatch)-1].Parsed

	if !exitPoint.IsZero() &&
		primitive.CompareTimestamp(lastOplog.Timestamp, batcher.syncer.fullSyncFinishPosition) > 0 &&
		primitive.CompareTimestamp(exitPoint, lastOplog.Timestamp) < 0 {
		// only run detail judgement when exit point is bigger than the last one
		l.Logger.Infof("%s exitPoint[%v] < lastOplog.Timestamp[%v]", batcher.syncer, exitPoint, lastOplog.Timestamp)
		var i int
		for i = range mergeBatch {
			// fmt.Println(exitPoint, mergeBatch[i].Parsed.Timestamp)
			if primitive.CompareTimestamp(exitPoint, mergeBatch[i].Parsed.Timestamp) < 0 {
				l.Logger.Infof("%s exitPoint[%v] < current.Timestamp[%v]", batcher.syncer,
					exitPoint, mergeBatch[i].Parsed.Timestamp)
				break
			}
		}
		return mergeBatch[:i], true
	}

	// judge if we should delay
	delay := getTargetDelay()
	if delay > 0 {
		firstOplog := mergeBatch[0].Parsed
		// do not wait delay when oplog time less than fullSyncFinishPosition
		if primitive.CompareTimestamp(firstOplog.Timestamp, batcher.syncer.fullSyncFinishPosition) > 0 {
			for {
				// only run sleep if delay > 0
				// re-fetch delay in every round
				delay = getTargetDelay()
				delayBoundary := time.Now().Unix() - delay + 3 // 3 is for NTP drift

				if utils.ExtractMongoTimestamp(firstOplog.Timestamp) > delayBoundary {
					l.Logger.Infof("%s --- wait target delay[%v seconds]: "+
						"first oplog timestamp[%v] > delayBoundary[%v], fullSyncFinishPosition[%v]",
						batcher.syncer, delay, firstOplog.Timestamp, delayBoundary,
						batcher.syncer.fullSyncFinishPosition)
					time.Sleep(5 * time.Second)

					// for ut only
					batcher.utBatchesDelay.delay++
				} else {
					break
				}
			}
		}
	}

	return mergeBatch, false
}

// BatchMore
/**
 * This function is used to gather oplogs together.
 * Honestly speaking, it's complicate so that reading unit tests may help you to make it more clear.
 * The reason this function is so complicated is that there are too many corner cases involved.
 * Return batched oplogs and barrier flag, set barrier if meet DDL.
 * i d i c u i
 *      | |
 */
func (batcher *Batcher) BatchMore() (genericOplogs [][]*oplog.GenericOplog, barrier bool, allEmpty bool, exit bool) {
	// picked raw oplogs and batching in sequence
	batcher.batchGroup = make([][]*oplog.GenericOplog, len(batcher.workerGroup))
	if batcher.barrierOplogs == nil {
		batcher.barrierOplogs = make([]*oplog.GenericOplog, 0)
	}

	// Have barrier Oplogs to performed
	if len(batcher.barrierOplogs) > 0 {
		for _, v := range batcher.barrierOplogs {
			filtered := false
			if batcher.barrierHasTxnTs {
				filtered = batcher.filterInnerOp(v.Parsed, batcher.barrierTxnTs)
			} else {
				filtered = batcher.filter(v.Parsed)
			}
			if filtered {
				batcher.lastFilterOplog = v.Parsed
				continue
			}
			if ddlFilter.Filter(v.Parsed) && !conf.Options.FilterDDLEnable {
				batcher.lastFilterOplog = v.Parsed
				continue
			}

			batcher.addIntoBatchGroup(v, true)
			//l.Logger.Infof("%s transfer barrierOplogs into batchGroup, i[%d], oplog[%v]", batcher.syncer, i, v.Parsed)
		}
		batcher.barrierOplogs = nil
		batcher.barrierHasTxnTs = false

		// no guard here: the barrier oplogs have already been moved into batchGroup
		return batcher.batchGroup, true, batcher.setLastOplog(), false
	}

	// try to get batch
	mergeBatch, exit := batcher.getBatchWithDelay()

	if mergeBatch == nil {
		return batcher.batchGroup, false, batcher.setLastOplog(), exit
	}

	stopAt := batcher.processMergeBatch(mergeBatch)
	if stopAt >= 0 {
		// the oplogs behind the barrier wait for it to be done
		batcher.remainLogs = mergeBatch[stopAt+1:]

		if !incrOrderingGuarantee() {
			return batcher.batchGroup, true, batcher.setLastOplog(), false
		}

		// advance lastOplog past the oplogs that processMergeBatch put in batchGroup
		batcher.setLastOplog()

		// Always report allEmpty=false: when the barrier is mergeBatch[0], or everything
		// before it was filtered, batchGroup is empty and setLastOplog() would report true,
		// which makes startBatcher's `!allEmpty` guard skip the barrier wait and the forced
		// checkpoint, letting the DDL overtake the DML already dispatched.
		return batcher.batchGroup, true, false, false
	}

	return batcher.batchGroup, false, batcher.setLastOplog(), exit
}

// inReplayTimeWindow drops entries past the realtime sentinel exit point that
// getBatchWithDelay delivers one extra entry for exit judgement, so they never
// trigger fatal feature checks.
func (batcher *Batcher) inReplayTimeWindow(ts primitive.Timestamp) bool {
	exitPoint := getExitPoint()
	if !exitPoint.IsZero() &&
		primitive.CompareTimestamp(ts, batcher.syncer.fullSyncFinishPosition) > 0 &&
		primitive.CompareTimestamp(ts, exitPoint) > 0 {
		return false
	}
	return true
}

// filterInnerOp evaluates an inner applyOps operation using the outer applyOps
// timestamp so inner synthetic timestamps (parent ordinal-1) are not wrongly
// dropped by time filters; the original timestamp is restored for progress.
func (batcher *Batcher) filterInnerOp(inner *oplog.PartialLog, outerTs primitive.Timestamp) bool {
	orig := inner.Timestamp
	inner.Timestamp = outerTs
	filtered := batcher.filter(inner)
	inner.Timestamp = orig
	return filtered
}

// processMergeBatch filters mergeBatch and distributes it into batcher.batchGroup. It returns
// the index of the barrier oplog that must run separately, or -1 when mergeBatch holds none.
func (batcher *Batcher) processMergeBatch(mergeBatch []*oplog.GenericOplog) int {
	for i, genericLog := range mergeBatch {
		if genericLog == nil || genericLog.Parsed == nil {
			continue
		}
		// Drop out-of-window entries before fatal checks, transaction buffering,
		// DDL handling and worker dispatch.
		if !batcher.inReplayTimeWindow(genericLog.Parsed.Timestamp) {
			batcher.lastFilterOplog = genericLog.Parsed
			continue
		}
		pLog := genericLog.Parsed
		if pLog.MultiOpType != nil && *pLog.MultiOpType == 2 {
			l.Logger.Crashf("unsupported applyOps multiOpType=2 at ts[%v] ns[%v]: not supported by this replay tool",
				pLog.Timestamp, pLog.Namespace)
			return -1
		}
		if pLog.Operation == "c" && len(pLog.Object) > 0 &&
			pLog.Object[0].Key == "upgradeDowngradeViewlessTimeseries" {
			l.Logger.Crashf("replay window crosses 9.0 FCV upgrade point "+
				"(upgradeDowngradeViewlessTimeseries at ts[%v]): not supported", pLog.Timestamp)
			return -1
		}
		// filter oplog such like Noop or with gid
		// PAY ATTENTION: we can't handle the oplog in transaction that has been filtered
		if batcher.filter(genericLog.Parsed) {
			// don't push to worker, set lastFilterOplog
			batcher.lastFilterOplog = genericLog.Parsed
			//l.Logger.Debugf("~~~~~~~~~filter %v %v", i, genericLog.Parsed)
			continue
		}

		// Transaction
		if txnMeta, txnOk := batcher.isTransaction(genericLog.Parsed); txnOk {
			//l.Logger.Debugf("~~~~~~~~~transaction %v %v", i, genericLog.Parsed)
			isRet, mustIndividual, deliveredOps := batcher.handleTransaction(txnMeta, genericLog)
			if !isRet {
				continue
			}
			if mustIndividual {
				batcher.barrierOplogs = deliveredOps
				batcher.barrierTxnTs = genericLog.Parsed.Timestamp
				batcher.barrierHasTxnTs = true

				allEmpty := batcher.setLastOplog()
				nimo.AssertTrue(allEmpty == true, "batcher.batchGroup don't be empty")
				return i
			} else {
				for _, ele := range deliveredOps {
					batcher.addIntoBatchGroup(ele, false)
				}
				continue
			}
		}

		// no transaction applyOps
		if genericLog.Parsed.Operation == "c" {
			operation, _ := oplog.ExtraCommandName(genericLog.Parsed.Object)
			if operation == "applyOps" {
				deliveredOps, err := oplog.ExtractInnerOps(&genericLog.Parsed.ParsedLog)
				if err != nil {
					l.Logger.Panicf("applyOps extract failed. err[%v] oplog[%v]",
						err, genericLog.Parsed.ParsedLog)
				}

				for _, ele := range deliveredOps {
					innerParsed := &oplog.PartialLog{ParsedLog: ele}
					if rawInner, mErr := bson.Marshal(ele); mErr == nil {
						innerParsed.RawSize = len(rawInner)
					}
					batcher.syncer.warnUnswitchableUniqueIndex(innerParsed)
					if batcher.filterInnerOp(innerParsed, genericLog.Parsed.Timestamp) {
						batcher.lastFilterOplog = innerParsed
						continue
					}
					batcher.addIntoBatchGroup(&oplog.GenericOplog{
						Raw:        nil,
						SourceTime: genericLog.SourceTime,
						Parsed:     innerParsed,
					}, false)
				}
				continue
			}
		}

		// current is ddl
		if ddlFilter.Filter(genericLog.Parsed) {

			if conf.Options.FilterDDLEnable {
				// the DDL runs as a barrier, so everything dispatched before it
				// is applied before the new routing can take effect
				batcher.syncer.trackOrderedNamespace(genericLog.Parsed)

				// DDL is executed as a barrier: it is handed to worker[0] on its own round
				batcher.barrierOplogs = append(batcher.barrierOplogs, genericLog)

				return i
			} else {
				// filter
				batcher.syncer.replMetric.AddFilter(1)
				// doesn't push to worker, set lastFilterOplog
				batcher.lastFilterOplog = genericLog.Parsed

				continue
			}
		}

		batcher.addIntoBatchGroup(genericLog, false)
	}

	return -1
}

func (batcher *Batcher) setLastOplog() bool {
	// all oplogs are filtered?
	allEmpty := true
	for _, ele := range batcher.batchGroup {
		if ele != nil && len(ele) > 0 {
			allEmpty = false
			rawLast := ele[len(ele)-1]
			if primitive.CompareTimestamp(rawLast.Parsed.Timestamp, batcher.lastOplog.Parsed.Timestamp) > 0 {
				batcher.lastOplog = rawLast
			}
		}
	}
	return allEmpty
}

// addIntoBatchGroup
// isBarrier
//
//	Barrier Oplogs(like DDL or Transaction) must execute sequentially and separately, send to batchGroup[0]
func (batcher *Batcher) addIntoBatchGroup(genericLog *oplog.GenericOplog, isBarrier bool) {
	if genericLog == fakeOplog {
		return
	}

	batcher.handler.Handle(genericLog.Parsed)

	var which uint32
	if isBarrier {
		which = 0
	} else {
		which = batcher.syncer.hasher.DistributeOplogByMod(genericLog.Parsed, len(batcher.workerGroup))
	}
	batcher.batchGroup[which] = append(batcher.batchGroup[which], genericLog)

	// l.Logger.Debugf("add into worker[%v]: %v", which, genericLog.Parsed.ParsedLog)
}

func (batcher *Batcher) isTransaction(partialLog *oplog.PartialLog) (oplog.TxnMeta, bool) {
	//l.Logger.Infof("isTransaction input oplog:%v lsid[%v] TxnNumber[%v] Object[%v]", partialLog,
	//	partialLog.ParsedLog.LSID, partialLog.ParsedLog.TxnNumber, partialLog.ParsedLog.Object)
	if partialLog.Operation == "c" {
		txnMeta, err := oplog.NewTxnMeta(partialLog.ParsedLog)
		if err != nil {
			return oplog.TxnMeta{}, false
		}

		return txnMeta, txnMeta.IsTxn()
	}

	return oplog.TxnMeta{}, false
}

func (batcher *Batcher) handleTransaction(txnMeta oplog.TxnMeta,
	genericLog *oplog.GenericOplog) (isRet bool, mustIndividual bool,
	deliveredOps []*oplog.GenericOplog) {
	err := batcher.txnBuffer.AddOp(txnMeta, genericLog)
	if err != nil {
		l.Logger.Panicf("%s add oplog to txnbuffer failed, err[%v] oplog[%v]",
			batcher.syncer, err, genericLog.Parsed.ParsedLog)
	}
	// the buffered entries only live in memory: hold the persisted checkpoint
	// below this transaction until its inner ops are acked by workers
	batcher.pinTxn(txnMeta.ID(), utils.TimeStampToInt64(genericLog.Parsed.Timestamp))

	// distributed transaction is abort, ignore these Oplogs and clear buffer
	if txnMeta.IsAbort() {
		err := batcher.txnBuffer.PurgeTxn(txnMeta)
		if err != nil {
			l.Logger.Panicf("%s cleaning up txnBuffer failed, err[%v] oplog[%v]",
				batcher.syncer, err, genericLog.Parsed.ParsedLog)
		}
		batcher.unpinTxn(txnMeta.ID())

		batcher.syncer.replMetric.AddFilter(1)
		batcher.lastFilterOplog = genericLog.Parsed
		return false, false, nil
	}

	if !txnMeta.IsCommit() {
		// transaction can not be committed
		return false, false, nil
	}

	haveCommandInTransaction := false
	mustIndividual = true
	// transaction can be commit now
	ops, errs := batcher.txnBuffer.GetTxnStream(txnMeta)
	for o := range ops {
		if o.Parsed.Operation == "c" {
			haveCommandInTransaction = true
		}

		// Raw will be filled in Send->LogEntryEncode.
		deliveredOps = append(deliveredOps, o)
	}
	// The data channel also closes on failure. Always consume the terminal
	// error instead of letting a select choose the closed data channel first.
	for err := range errs {
		if err != nil {
			l.Logger.Panicf("error replaying transaction, err[%v]", err)
		}
	}

	// Individual transaction that do not have command can run with other CURD oplog
	if !txnMeta.IsCommitOp() && !haveCommandInTransaction &&
		genericLog.Parsed.PrevOpTime.String() == emptyPrevRaw.String() {
		mustIndividual = false
	}
	// transaction applyOps that do not have command can run in parallel
	if haveCommandInTransaction {
		mustIndividual = true
	}

	err = batcher.txnBuffer.PurgeTxn(txnMeta)
	if err != nil {
		l.Logger.Panicf("error cleaning up transaction buffer, err[%v]", err)
	}
	if len(deliveredOps) == 0 {
		// A validated empty/fully filtered transaction has no worker operations
		// to ACK. Complete its lifecycle here, keeping all other pins intact.
		batcher.unpinTxn(txnMeta.ID())
		batcher.syncer.replMetric.AddFilter(1)
		batcher.lastFilterOplog = genericLog.Parsed
		return false, false, nil
	}
	// inner ops carry timestamps up to the commit ts (see ExtractInnerOps);
	// keep the pin until workers ack them
	batcher.stageTxnPinRelease(txnMeta.ID(), utils.TimeStampToInt64(genericLog.Parsed.Timestamp))

	return true, mustIndividual, deliveredOps
}

func (batcher *Batcher) moveToNextQueue() {
	batcher.nextQueue++
	batcher.nextQueue = batcher.nextQueue % uint64(len(batcher.syncer.logsQueue))
}

func (batcher *Batcher) currentQueue() uint64 {
	return batcher.nextQueue
}
