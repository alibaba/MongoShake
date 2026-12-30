package sourceReader

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

const (
	QueryTs    = "ts"
	QueryOpGT  = "$gt"
	QueryOpGTE = "$gte"

	localDB = "local"
)

const (
	// MaxCappedRetry is the maximum number of automatic cursor reset retries
	// when CappedPositionLost error occurs before treating it as fatal.
	MaxCappedRetry = utils.VarOplogReaderMaxCappedRetry
)

// TimeoutError defines mongodb query executed timeout
var TimeoutError = errors.New("read next log timeout, It shouldn't be happen")
var CollectionCappedError = errors.New("collection capped error")
var CollectionCappedFatalError = errors.New("collection capped error persists after max retries, fatal")

// AnchorPersistOutcome is the result of the durable anchor hook. Conflict /
// NotOwner / Uncertain / GuardFailed are NOT success: the reader discards the
// pending decision and converges to the current durable anchor (#1052 HA P1).
type AnchorPersistOutcome int

const (
	PersistOK AnchorPersistOutcome = iota
	PersistConflict
	PersistNotOwner
	PersistUncertain
	PersistGuardFailed
)

// initSubState tracks the pending-initial protocol (S1). S2 (normal cursor)
// begins at Find success, not at first payload (#1052 v3 review P2-3).
type initSubState int

const (
	stateInitializing initSubState = iota
	stateNeedDurableReload
	stateAwaitOwner
)

// OplogReader represents stream reader from mongodb that specified
// by an url. And with query options. user can iterate oplogs.
type OplogReader struct {
	// source mongo address url
	src     string
	replset string

	// mongo oplog reader
	conn         *utils.MongoCommunityConn
	oplogsCursor *mongo.Cursor

	// query statement and current max cursor
	query bson.M

	// oplog channel
	oplogChan    chan *retOplog
	fetcherExist bool
	fetcherLock  sync.Mutex

	firstRead bool

	// cappedErrorCount tracks consecutive CappedPositionLost errors
	cappedErrorCount int

	// anchorPersist durably records an adjusted starting point before the
	// clamped stream flows. Without it a restart would forget the adjustment
	// and skip the gap (#1052 review P1), so no hook means no clamp. It carries
	// the original anchor the decision was based on so the storage layer can
	// fence stale decisions with a conditional write.
	anchorPersist func(originalTs, clampedTs int64) (AnchorPersistOutcome, error)

	// pending-initial protocol injections (#1052 HA P1). ownerCheck gates the
	// S1 entry on leadership; durableRead re-reads the durable anchor for
	// convergence; initialTs is the configured start for the no-record case.
	ownerCheck  func() bool
	durableRead func() (ts int64, exist bool, err error)
	initialTs   int64
	initState   initSubState

	// initGen is a local cancellation token for the in-flight initial attempt.
	// It is NOT a cross-process epoch (storage CAS/unique index fences owners).
	genLock sync.Mutex
	initGen uint64

	// delivered observes the first real oplog payload (assertions only; the S2
	// boundary is Find success, not delivery).
	delivered atomic.Bool

	// probe overrides for tests; nil means the real probes. The serving !=
	// primary semantics cannot be exercised on single-node fixtures otherwise.
	servingProbe func() int64
	primaryProbe func() int64

	// findOverride injects the Find boundary for tests (e.g. a one-shot failure);
	// nil means the real oplog Find.
	findOverride func(ctx context.Context, query bson.M, opts *options.FindOptions) (*mongo.Cursor, error)
}

// NewOplogReader creates reader with mongodb url
func NewOplogReader(src string, replset string) *OplogReader {
	return &OplogReader{
		src:       src,
		replset:   replset,
		query:     bson.M{},
		oplogChan: make(chan *retOplog, 10*conf.Options.IncrSyncReaderFetchBatchSize), // ten times of batchSize
		firstRead: true,
	}
}

func (or *OplogReader) String() string {
	return fmt.Sprintf("oplogReader[src:%s replset:%s]", utils.BlockMongoUrlPassword(or.src, "***"),
		or.replset)
}

func (or *OplogReader) Name() string {
	return utils.VarIncrSyncMongoFetchMethodOplog
}

// SetQueryTimestampOnEmpty set internal timestamp if
// not exist in this or. initial stage most of the time
func (or *OplogReader) SetQueryTimestampOnEmpty(ts interface{}) {
	tsB := ts.(int64)
	if _, exist := or.query[QueryTs]; !exist {
		l.Logger.Infof("set query timestamp: %v", utils.ExtractTimestampForLog(tsB))
		or.initialTs = tsB
		or.UpdateQueryTimestamp(tsB)
	}
}

func (or *OplogReader) UpdateQueryTimestamp(ts int64) {
	or.query[QueryTs] = bson.M{QueryOpGT: utils.Int64ToTimestamp(ts)}
	// per-batch query anchor advance: noisy in steady state, keep at debug;
	// the initial anchor is reported once via SetQueryTimestampOnEmpty.
	l.Logger.Debugf("update or.query to %v", or.query)
}

// SetAnchorPersistHook installs the durable writer for an adjusted starting
// point. The syncer wires it to the checkpoint manager's conditional AdjustAnchor;
// the hook reports Conflict/NotOwner/Uncertain/GuardFailed so the reader converges
// to the current durable anchor instead of streaming from a stale decision.
func (or *OplogReader) SetAnchorPersistHook(hook func(originalTs, clampedTs int64) (AnchorPersistOutcome, error)) {
	or.anchorPersist = hook
}

// SetInitialProtocolInjections wires the pending-initial protocol dependencies.
// ownerCheck nil means always-owner (non-quorum); durableRead nil disables
// convergence (the reader then blocks on any non-OK hook outcome).
func (or *OplogReader) SetInitialProtocolInjections(ownerCheck func() bool, durableRead func() (int64, bool, error), initialTs int64) {
	or.ownerCheck = ownerCheck
	or.durableRead = durableRead
	or.initialTs = initialTs
}

func (or *OplogReader) currentGen() uint64 {
	or.genLock.Lock()
	defer or.genLock.Unlock()
	return or.initGen
}

func (or *OplogReader) bumpGen() {
	or.genLock.Lock()
	or.initGen++
	or.genLock.Unlock()
}

func (or *OplogReader) getQueryTimestamp() int64 {
	return utils.TimeStampToInt64(or.query[QueryTs].(bson.M)[QueryOpGT].(primitive.Timestamp))
}

// CurrentQueryTimestamp reports the active query anchor (observability / tests).
func (or *OplogReader) CurrentQueryTimestamp() int64 {
	return or.getQueryTimestamp()
}

// HasOpenCursor reports whether a cursor is currently open (observability / tests).
func (or *OplogReader) HasOpenCursor() bool {
	return or.oplogsCursor != nil
}

// Next returns an oplog by raw bytes which is []byte
func (or *OplogReader) Next() ([]byte, error) {
	return or.get()
}

// NextOplog returns an oplog by oplog.GenericOplog struct
func (or *OplogReader) NextOplog() (log *oplog.GenericOplog, err error) {
	var raw []byte
	if raw, err = or.Next(); err != nil {
		return nil, err
	}

	log = &oplog.GenericOplog{Raw: raw, Parsed: new(oplog.PartialLog)}
	if err = bson.Unmarshal(raw, log.Parsed); err != nil {
		return nil, err
	}
	return log, nil
}

// internal get next oplog. Used in Next() and NextOplog(). The channel and current function may both return
// timeout which is acceptable.
func (or *OplogReader) get() (log []byte, err error) {
	select {
	case ret := <-or.oplogChan:
		return ret.log, ret.err
	case <-time.After(time.Second * time.Duration(conf.Options.IncrSyncReaderBufferTime)):
		return nil, TimeoutError
	}
}

// StartFetcher start fetcher if not exist
func (or *OplogReader) StartFetcher() {
	if or.fetcherExist == true {
		return
	}

	or.fetcherLock.Lock()
	if or.fetcherExist == false { // double check
		or.fetcherExist = true
		go or.fetcher()
	}
	or.fetcherLock.Unlock()
}

// fetch oplog tp store disk queue or memory
func (or *OplogReader) fetcher() {
	defer func() {
		if fetcherDone != nil {
			or.releaseCursor()
			if or.conn != nil {
				or.conn.Close()
			}
			close(fetcherDone)
		}
	}()
	l.Logger.Infof("start %s fetcher with src[%v] replica-name[%v] query-ts[%v]",
		or.String(), utils.BlockMongoUrlPassword(or.src, "***"), or.replset,
		or.query[QueryTs].(bson.M)[QueryOpGT].(primitive.Timestamp))
	for {
		if fetcherStop != nil {
			select {
			case <-fetcherStop:
				return
			default:
			}
		}
		if err := or.EnsureNetwork(); err != nil {
			// EnsureNetwork returns CollectionCappedError when queryTs falls behind oldest oplog.
			// Count consecutive capped errors and escalate to fatal after MaxCappedRetry.
			if errors.Is(err, CollectionCappedError) {
				or.cappedErrorCount++
				l.Logger.Errorf("oplog collection capped error from EnsureNetwork [%d/%d]",
					or.cappedErrorCount, MaxCappedRetry)
				if or.cappedErrorCount > MaxCappedRetry {
					or.oplogChan <- &retOplog{nil, CollectionCappedFatalError}
				} else {
					or.oplogChan <- &retOplog{nil, err}
				}
			} else {
				or.oplogChan <- &retOplog{nil, err}
			}
			time.Sleep(1 * time.Second)
			continue
		}

		if !or.oplogsCursor.TryNext(context.Background()) {
			if err := or.oplogsCursor.Err(); err != nil {
				// some internal error. need rebuild the oplogsCursor
				or.releaseCursor()
				if utils.IsCollectionCappedError(err) {
					or.cappedErrorCount++
					l.Logger.Errorf("oplog collection capped may happen [%d/%d]: %v",
						or.cappedErrorCount, MaxCappedRetry, err)
					if or.cappedErrorCount > MaxCappedRetry {
						l.Logger.Errorf("oplog collection capped error persists after %d retries, treating as fatal",
							MaxCappedRetry)
						or.oplogChan <- &retOplog{nil, CollectionCappedFatalError}
					} else {
						or.oplogChan <- &retOplog{nil, CollectionCappedError}
					}
				} else {
					e := fmt.Errorf("get next oplog failed, release oplogsIterator, %s", err.Error())
					or.oplogChan <- &retOplog{nil, e}
				}
				// wait a moment
				time.Sleep(1 * time.Second)
			} else {
				// query timeout
				or.oplogChan <- &retOplog{nil, TimeoutError}
			}
			continue
		}

		// successfully read data, reset capped error counter
		or.cappedErrorCount = 0
		or.delivered.Store(true)
		or.oplogChan <- &retOplog{cloneOplogRaw(or.oplogsCursor.Current), nil}
	}
}

func cloneOplogRaw(raw bson.Raw) bson.Raw {
	if raw == nil {
		return nil
	}
	return append(bson.Raw(nil), raw...)
}

// EnsureNetwork establish the mongodb connection at first
// if current connection is not ready or disconnected
func (or *OplogReader) EnsureNetwork() (err error) {
	if or.oplogsCursor != nil {
		return nil
	}
	l.Logger.Infof("%s ensure network", or.String())

	if or.conn == nil || (or.conn != nil && !or.conn.IsGood()) {
		if or.conn != nil {
			or.conn.Close()
		}
		// reconnect
		if or.conn, err = utils.NewMongoCommunityConnWithTLS(or.src, conf.Options.MongoConnectMode, true,
			utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault,
			conf.Options.SourceTLSConfig()); or.conn == nil || err != nil {
			err = fmt.Errorf("oplog_reader reconnect mongo instance [%s] error. %s", utils.SafeMongoTargetForURL(or.src), err.Error())
			return err
		}
	}

	findOptions := options.Find().SetBatchSize(int32(conf.Options.IncrSyncReaderFetchBatchSize)).
		SetNoCursorTimeout(true).
		SetCursorType(options.TailableAwait).
		SetMaxAwaitTime(time.Millisecond * 1000).
		SetOplogReplay(true)

	var queryTs int64
	// the given oplog timestamp shouldn't bigger than the newest
	if or.firstRead == true {
		if err := or.adjustFutureStartPosition(); err != nil {
			return err
		}
	}

	/*
	 * the given oplog timestamp shouldn't smaller than the oldest.
	 * this may happen when collection capped.
	 */
	oldestTs := or.getOldestTimestamp()
	queryTs = or.getQueryTimestamp()
	if oldestTs > queryTs {
		// bugfix v2.8.10: a lost real position must fail on the first read too,
		// not only on later ones. Only the "start from earliest" sentinel (no
		// usable checkpoint) may continue here; a real position that fell out of
		// this member's window would silently skip the changes in between and
		// poison every later replay (#1046).
		if !or.firstRead || queryTs > (1<<32) {
			l.Logger.Errorf("oplog_reader queryTs[%v] is behind oldest oplog[%v], oplog may have been overwritten (CappedPositionLost)",
				utils.ExtractTimestampForLog(queryTs), utils.ExtractTimestampForLog(oldestTs))
			return CollectionCappedError
		}
		l.Logger.Warnf("oplog_reader current starting point[%v] is smaller than the oldest timestamp[%v]!",
			utils.ExtractTimestampForLog(queryTs), utils.ExtractTimestampForLog(oldestTs))
	}

	if or.findOverride != nil {
		or.oplogsCursor, err = or.findOverride(context.Background(), or.query, findOptions)
	} else {
		or.oplogsCursor, err = or.conn.Client.Database(localDB).Collection(utils.OplogNS).Find(context.Background(),
			or.query, findOptions)
	}
	if or.oplogsCursor == nil || err != nil {
		err = fmt.Errorf("oplog_reader Find mongo instance [%s] error. %s", utils.SafeMongoTargetForURL(or.src), err.Error())
		l.Logger.Warnf("oplog_reader failed err[%v] or.query[%v]", err, or.query)
		return err
	}
	// S2 begins at Find success (initial protocol confirmed), NOT at first
	// payload. Flipping firstRead only here means a Find failure leaves the
	// reader in S1, so a retry re-runs the initial gate without re-clamping a
	// confirmed anchor (#1052 v3 review P2-3).
	or.firstRead = false

	l.Logger.Infof("%s generates new cursor query[%v]", or.String(), or.query)

	return
}

// clampFuturePosition returns the serving member's newest as the adjusted
// anchor only when the start is genuinely future: ahead of both the serving
// member and the primary. A start ahead of a lagging serving member but not of
// the primary is valid checkpoint progress and must not be rewritten. Either
// probe returning <= 0 means it failed; never rewrite on a failed probe.
func clampFuturePosition(queryTs, servingNewest, primaryNewest int64) int64 {
	if servingNewest > 0 && primaryNewest > 0 && queryTs > servingNewest && queryTs > primaryNewest {
		return servingNewest
	}
	return queryTs
}

// adjustFutureStartPosition runs on the first read only (S1). When the starting
// point is genuinely future, it persists the adjusted anchor BEFORE any oplog
// flows: a volatile-only clamp is forgotten on restart, which then clamps to a
// later newest and skips everything in between (#1049, #1052 review P1). The
// pending-initial protocol gates on ownership and converges stale decisions to
// the current durable anchor (#1052 HA P1).
func (or *OplogReader) adjustFutureStartPosition() error {
	// S1 entry gate: ownership before any probe/Find. A non-owner must not enter
	// Streaming just because its query happens to be valid (#1052 v3 review P1-2).
	if or.ownerCheck != nil && !or.ownerCheck() {
		or.initState = stateAwaitOwner
		return fmt.Errorf("oplog_reader not the quorum leader, awaiting ownership before initializing the anchor")
	}
	if or.initState == stateAwaitOwner {
		or.initState = stateNeedDurableReload // regained ownership: re-read durable first
	}
	if or.initState == stateNeedDurableReload {
		ts, exist, err := or.readDurable()
		if err != nil {
			return fmt.Errorf("oplog_reader durable reload pending, no probe/write this attempt: %w", err)
		}
		if exist {
			or.UpdateQueryTimestamp(ts)
		} else {
			or.UpdateQueryTimestamp(or.initialTs)
		}
		or.initState = stateInitializing
	}

	genAtStart := or.currentGen()
	newestTs := or.getNewestTimestamp()
	queryTs := or.getQueryTimestamp()
	if newestTs <= 0 {
		l.Logger.Warnf("%s newest oplog probe failed on first read, a future starting point would not be clamped", or.String())
		return nil
	}
	if queryTs <= newestTs {
		return nil
	}
	// probe the primary only for a candidate ahead of the serving member
	primaryTs, probeErr := or.getPrimaryNewestTimestamp()
	if probeErr == nil && primaryTs <= 0 {
		probeErr = fmt.Errorf("probe returned invalid timestamp %d", primaryTs)
	}
	if probeErr != nil {
		// Already known: queryTs > servingNewest. Letting this pass would latch
		// firstRead=false and wait at the future point forever — the original
		// #1049 silent skip. Block and retry like a persist failure instead.
		// The address and cause are included so operators can tell election,
		// DNS, auth and TLS failures apart (review M2).
		return fmt.Errorf("oplog_reader primary newest probe failed, starting point[%v] ahead of serving newest[%v]: %w — retry",
			utils.ExtractTimestampForLog(queryTs), utils.ExtractTimestampForLog(newestTs), probeErr)
	}
	// pre-cancel: a local generation bump during the probes aborts before any
	// conditional write is issued (#1052 v4 review T6a).
	if or.currentGen() != genAtStart {
		return or.discardAndRebuildInitialAnchor(PersistUncertain, nil)
	}
	return or.applyFuturePositionDecision(queryTs, newestTs, primaryTs)
}

// applyFuturePositionDecision is the probe-free core of the clamp so the
// serving != primary semantics can be tested without a lagging secondary.
func (or *OplogReader) applyFuturePositionDecision(queryTs, servingNewest, primaryNewest int64) error {
	if servingNewest <= 0 {
		l.Logger.Warnf("%s newest oplog probe failed on first read, a future starting point would not be clamped", or.String())
		return nil
	}
	if queryTs <= servingNewest {
		return nil
	}
	if primaryNewest <= 0 {
		// Already known: queryTs > servingNewest. Letting this pass would latch
		// firstRead=false and wait at the future point forever — the original
		// #1049 silent skip. Block and retry like a persist failure instead.
		return fmt.Errorf("oplog_reader primary newest probe failed, starting point[%v] ahead of serving newest[%v]: retry",
			utils.ExtractTimestampForLog(queryTs), utils.ExtractTimestampForLog(servingNewest))
	}
	clamped := clampFuturePosition(queryTs, servingNewest, primaryNewest)
	if clamped == queryTs {
		l.Logger.Infof("%s starting point[%v] is ahead of the serving member newest[%v] but not of the primary newest[%v], waiting for the member to catch up (a delayed/hidden member waits out its full delay)",
			or.String(), utils.ExtractTimestampForLog(queryTs), utils.ExtractTimestampForLog(servingNewest), utils.ExtractTimestampForLog(primaryNewest))
		return nil
	}
	if or.anchorPersist == nil {
		l.Logger.Warnf("%s no anchor persist hook, starting point[%v] ahead of the newest[%v] is left unchanged",
			or.String(), utils.ExtractTimestampForLog(queryTs), utils.ExtractTimestampForLog(servingNewest))
		return nil
	}
	genAtDecision := or.currentGen()
	outcome, err := or.anchorPersist(queryTs, clamped)
	// post-cancel: the write may already have committed, so this cannot promise
	// "no write"; treat as uncertain, forbid opening the stream from the stale
	// decision, and re-read durable to confirm (#1052 v4 review T6b).
	if or.currentGen() != genAtDecision {
		outcome = PersistUncertain
	}
	if outcome == PersistOK && err == nil {
		l.Logger.Warnf("oplog_reader current starting point[%v] is bigger than the newest timestamp[%v], adjust the starting point to the newest and persist it",
			utils.ExtractTimestampForLog(queryTs), utils.ExtractTimestampForLog(servingNewest))
		// write back so the Find below and any later cursor rebuild use the
		// adjusted anchor; waiting at the future point would silently skip
		// every change between newest and it (#1049).
		or.UpdateQueryTimestamp(clamped)
		return nil
	}
	return or.discardAndRebuildInitialAnchor(outcome, err)
}

// discardAndRebuildInitialAnchor is the convergence transition executed by the
// fetcher itself on any non-OK hook outcome: discard the pending decision,
// re-read the durable anchor, and rebuild the initial start. It does NOT depend
// on poll re-entry, and never re-issues a conditional write with the stale query
// (#1052 v3 review P1-3). A failed re-read leaves NeedDurableReload so the next
// attempt only re-reads.
func (or *OplogReader) discardAndRebuildInitialAnchor(outcome AnchorPersistOutcome, cause error) error {
	or.bumpGen()
	or.releaseCursor()
	or.initState = stateNeedDurableReload
	ts, exist, err := or.readDurable()
	if err != nil {
		return fmt.Errorf("oplog_reader initial anchor discarded (outcome=%d), durable reload failed: %w", outcome, err)
	}
	if exist {
		or.UpdateQueryTimestamp(ts)
	} else {
		or.UpdateQueryTimestamp(or.initialTs)
	}
	or.firstRead = true
	or.initState = stateInitializing
	return fmt.Errorf("oplog_reader initial anchor discarded (outcome=%d), rebuilt from durable=%d exist=%v: %v", outcome, ts, exist, cause)
}

func (or *OplogReader) readDurable() (int64, bool, error) {
	if or.durableRead == nil {
		return 0, false, errors.New("no durable reader injected for convergence")
	}
	return or.durableRead()
}

// get newest oplog
func (or *OplogReader) getNewestTimestamp() int64 {
	if or.servingProbe != nil {
		return or.servingProbe()
	}
	ts, _ := utils.GetNewestTimestampByConn(or.conn)
	return ts
}

// getPrimaryNewestTimestamp probes the actual primary of the serving member's
// replica set, to tell a genuinely future checkpoint from a valid one ahead of
// a lagging secondary. Read preference alone is not enough: a directConnection
// URI pins the driver to one node (Single topology ignores readpref), so the
// primary address is taken from the serving member's isMaster response and
// probed directly. isMaster (not hello) keeps 4.x sources working. Errors carry
// the address and cause; the caller blocks and retries (no silent fail-open).
// Note: the discovered primary address must be reachable from the collector;
// single-node tunnel deployments must forward it too (review M2, documented).
func (or *OplogReader) getPrimaryNewestTimestamp() (int64, error) {
	if or.primaryProbe != nil {
		return or.primaryProbe(), nil
	}
	var hello bson.M
	if err := or.conn.Client.Database("admin").RunCommand(context.Background(), bson.D{{Key: "isMaster", Value: 1}}).Decode(&hello); err != nil {
		return 0, fmt.Errorf("isMaster on serving member: %w", err)
	}
	addr, _ := hello["primary"].(string)
	if addr == "" {
		return 0, errors.New("no primary in isMaster response (election in progress, or a loadBalanced/standalone source)")
	}
	ts, err := utils.GetNewestTimestampByUrlWithTLS(primaryProbeURL(or.src, addr), false,
		utils.VarMongoConnectModeStandalone, conf.Options.SourceTLSConfig())
	if err != nil {
		return 0, fmt.Errorf("probe primary %s: %w", addr, err)
	}
	return ts, nil
}

// primaryProbeURL builds a direct connection to the discovered primary.
// The userinfo is carried over RAW: NewMongoCommunityConn runs EncodeMongoURI
// on the probe URL exactly like the main connection, so pre-encoding here
// would double-escape special-character passwords (review B1). The source
// path (path-derived authSource) and connection options (authSource,
// authMechanism, tls, ...) are inherited; only the topology pinning is
// replaced by directConnection to the primary.
func primaryProbeURL(src, addr string) string {
	rest, _ := strings.CutPrefix(src, "mongodb://")
	userInfo := ""
	if at := strings.LastIndex(rest, "@"); at != -1 {
		userInfo = rest[:at] + "@"
		rest = rest[at+1:]
	}
	hostPart := rest
	rawQuery := ""
	if h, q, ok := strings.Cut(rest, "?"); ok {
		hostPart = h
		rawQuery = q
	}
	path := "/"
	if slash := strings.Index(hostPart, "/"); slash != -1 {
		path = hostPart[slash:]
		hostPart = hostPart[:slash]
	}
	if hostPart == "" {
		hostPart = addr
	}
	return "mongodb://" + userInfo + addr + path + "?" + rewriteProbeQuery(rawQuery)
}

func rewriteProbeQuery(rawQuery string) string {
	var kept []string
	var seps []byte
	for i := 0; i <= len(rawQuery); {
		j := i
		for j < len(rawQuery) && rawQuery[j] != '&' && rawQuery[j] != ';' {
			j++
		}
		segment := rawQuery[i:j]
		if segment != "" && !isProbeTopologyOption(segment) {
			var sep byte = '&'
			if i > 0 {
				sep = rawQuery[i-1]
			}
			kept = append(kept, segment)
			seps = append(seps, sep)
		}
		if j >= len(rawQuery) {
			break
		}
		i = j + 1
	}
	var b strings.Builder
	for i, segment := range kept {
		if i > 0 {
			b.WriteByte(seps[i])
		}
		b.WriteString(segment)
	}
	if b.Len() > 0 {
		b.WriteByte('&')
	}
	b.WriteString("directConnection=true")
	return b.String()
}

func isProbeTopologyOption(segment string) bool {
	keyRaw, _, _ := strings.Cut(segment, "=")
	key, err := url.QueryUnescape(keyRaw)
	if err != nil {
		return false
	}
	switch strings.ToLower(key) {
	case "directconnection", "replicaset", "connect", "loadbalanced":
		return true
	}
	return false
}

// get oldest oplog
func (or *OplogReader) getOldestTimestamp() int64 {
	ts, _ := utils.GetOldestTimestampByConn(or.conn)
	return ts
}

func (or *OplogReader) releaseCursor() {
	if or.oplogsCursor != nil {
		_ = or.oplogsCursor.Close(context.Background())
	}
	or.oplogsCursor = nil
}

func (or *OplogReader) FetchNewestTimestamp() (interface{}, error) {
	return nil, fmt.Errorf("interface not implement")
}

// fetcherStop/fetcherDone are a bounded shutdown/join seam for tests that run a
// real fetcher; nil in production. They do not alter initialization or retry.
var (
	fetcherStop <-chan struct{}
	fetcherDone chan<- struct{}
)

// SetFetcherLifecycle installs the test shutdown/join channels for the fetcher.
func SetFetcherLifecycle(stop <-chan struct{}, done chan<- struct{}) {
	fetcherStop, fetcherDone = stop, done
}
