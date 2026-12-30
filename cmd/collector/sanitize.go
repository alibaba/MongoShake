package main

import (
	"fmt"
	"go.mongodb.org/mongo-driver/v2/bson"
	"sort"
	"strings"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	"github.com/alibaba/MongoShake/v2/collector/filter"
	utils "github.com/alibaba/MongoShake/v2/common"
)

var validFilterOpTypes = map[string]struct{}{
	"i": {},
	"u": {},
	"d": {},
	"c": {},
}

const validFilterOpTypesText = "{i, u, d, c}"

// priority use mongo_s_url
func getSourceDbUrl() (string, error) {
	var source string

	if len(conf.Options.MongoSUrl) != 0 {
		source = conf.Options.MongoSUrl
	} else {
		if len(conf.Options.MongoUrls) > 0 {
			source = conf.Options.MongoUrls[0]
		} else {
			return source, fmt.Errorf("mongo_urls && mongo_s_url should not all be empty")
		}
	}

	return source, nil
}

func SanitizeOptions() error {
	// compatible with old version
	if err := handleDeprecateConf(); err != nil {
		return err
	}

	// default value
	if err := checkDefaultValue(); err != nil {
		return err
	}

	// validate configured client certificates before any network probe
	if err := conf.Options.ValidateTLSClientConfig(); err != nil {
		return err
	}

	// check connection
	if err := checkConnection(); err != nil {
		return err
	}

	// judge conflict value
	return checkConflict()
}

// checkIneffectiveOptions returns warnings for option combinations that are accepted but have no
// effect. The caller logs them after the logger is initialized.
func checkIneffectiveOptions() []string {
	warnings := wTimeoutMSWarnings()

	if !conf.Options.IncrSyncBarrierOrderingEnable {
		return warnings
	}
	// the guarantee needs a direct tunnel, every other tunnel hands ordering to its own receiver
	if conf.Options.Tunnel != utils.VarTunnelDirect {
		warnings = append(warnings, fmt.Sprintf("incr_sync.barrier.ordering_enable is set but "+
			"incr_sync.tunnel[%v] != '%v': this tunnel hands ordering to its own receiver, so the "+
			"DDL/DML ordering guarantee is not supported and the switch has no effect",
			conf.Options.Tunnel, utils.VarTunnelDirect))
	}
	// the barrier is per-syncer, and a shard cluster runs one syncer per shard
	if conf.Options.IsShardCluster() {
		warnings = append(warnings, "incr_sync.barrier.ordering_enable is set but the source is a "+
			"shard cluster, where every shard has its own syncer: DDL/DML ordering across shards is "+
			"not guaranteed")
	}

	return warnings
}

func wTimeoutMSWarnings() []string {
	type uriRef struct {
		label string
		uri   string
	}
	var refs []uriRef
	for i, u := range conf.Options.MongoUrls {
		refs = append(refs, uriRef{fmt.Sprintf("mongo_urls[%d]", i), u})
	}
	if conf.Options.MongoCsUrl != "" {
		refs = append(refs, uriRef{"mongo_cs_url", conf.Options.MongoCsUrl})
	}
	if conf.Options.MongoSUrl != "" {
		refs = append(refs, uriRef{"mongo_s_url", conf.Options.MongoSUrl})
	}
	if conf.Options.Tunnel == utils.VarTunnelDirect {
		for i, u := range conf.Options.TunnelAddress {
			refs = append(refs, uriRef{fmt.Sprintf("tunnel.address[%d]", i), u})
		}
	}
	if conf.Options.CheckpointStorageUrl != "" {
		refs = append(refs, uriRef{"checkpoint.storage.url", conf.Options.CheckpointStorageUrl})
	}

	seen := make(map[string]struct{}, len(refs))
	var warnings []string
	for _, ref := range refs {
		if ref.uri == "" {
			continue
		}
		if _, ok := seen[ref.uri]; ok {
			continue
		}
		seen[ref.uri] = struct{}{}
		if !utils.MongoURIHasWTimeoutMS(ref.uri) {
			continue
		}
		warnings = append(warnings, fmt.Sprintf("%s (%s) sets wTimeoutMS, which MongoDB Go driver v2 ignores: "+
			"write commands no longer send writeConcern.wtimeout. Remove wTimeoutMS or set timeoutMS for a "+
			"client-side operation bound (not equivalent: timeoutMS aborts the whole operation instead of "+
			"only the server-side majority wait)",
			ref.label, utils.SafeMongoTargetForURL(ref.uri)))
	}
	return warnings
}

func handleDeprecateConf() error {
	// IncrSyncTunnel has deprecated since v2.4.1
	if conf.Options.Tunnel == "" && conf.Options.IncrSyncTunnel != "" {
		conf.Options.Tunnel = conf.Options.IncrSyncTunnel
	}
	// IncrSyncTunnelAddress has deprecated since v2.4.1
	if len(conf.Options.TunnelAddress) == 0 && len(conf.Options.IncrSyncTunnelAddress) != 0 {
		conf.Options.TunnelAddress = conf.Options.IncrSyncTunnelAddress
	}
	// IncrSyncTunnelMessage has deprecated since v2.4.1
	if conf.Options.TunnelMessage == "" && conf.Options.IncrSyncTunnelMessage != "" {
		conf.Options.TunnelMessage = conf.Options.IncrSyncTunnelMessage
	}

	// HTTPListenPort has deprecated since v2.4.1
	if conf.Options.HTTPListenPort != 0 && conf.Options.IncrSyncHTTPListenPort == 0 {
		conf.Options.IncrSyncHTTPListenPort = conf.Options.HTTPListenPort
	}
	// SystemProfile has deprecated since v2.4.1
	if conf.Options.SystemProfile != 0 && conf.Options.SystemProfilePort == 0 {
		conf.Options.SystemProfilePort = conf.Options.SystemProfile
	}
	return nil
}

// sanitizeLogOptions defaults and validates the log options. It is split out of
// checkDefaultValue so the caller can bring up the logger before the rest of
// SanitizeOptions runs, making later configuration errors land in the log file.
func sanitizeLogOptions() error {
	if conf.Options.LogLevel == "" {
		conf.Options.LogLevel = utils.VarLogLevelInfo
	} else if conf.Options.LogLevel != utils.VarLogLevelDebug && conf.Options.LogLevel != utils.VarLogLevelInfo &&
		conf.Options.LogLevel != utils.VarLogLevelWarning && conf.Options.LogLevel != utils.VarLogLevelError {
		return fmt.Errorf("log.level should in {debug, info, warning, error}")
	}
	if conf.Options.LogDirectory == "" {
		conf.Options.LogDirectory = "logs"
	}
	if conf.Options.LogFileName == "" {
		conf.Options.LogFileName = "mongoshake.log"
	}
	if conf.Options.LogMaxSizeMb == 0 {
		conf.Options.LogMaxSizeMb = 20
	}
	if conf.Options.LogMaxAge == 0 {
		conf.Options.LogMaxAge = 7
	}
	return nil
}

func checkDefaultValue() error {
	// 1. global
	if conf.Options.Id == "" {
		conf.Options.Id = "mongoshake"
	}
	if conf.Options.SystemProfilePort <= 0 {
		conf.Options.SystemProfilePort = 9200
	}

	if err := sanitizeLogOptions(); err != nil {
		return err
	}
	filterOpTypes, err := normalizeFilterOpTypes(conf.Options.FilterOpTypes)
	if err != nil {
		return err
	}
	conf.Options.FilterOpTypes = filterOpTypes

	if conf.Options.SyncMode == "" {
		conf.Options.SyncMode = utils.VarSyncModeIncr
	} else if conf.Options.SyncMode != utils.VarSyncModeAll &&
		conf.Options.SyncMode != utils.VarSyncModeFull &&
		conf.Options.SyncMode != utils.VarSyncModeIncr {
		return fmt.Errorf("sync_mode should in {all, full, incr}")
	}
	if len(conf.Options.MongoSUrl) == 0 {
		if len(conf.Options.MongoUrls) == 0 {
			return fmt.Errorf("mongo_s_url and mongo_urls cannot be empty at the same time")
		}
	}
	if conf.Options.MongoConnectMode == "" {
		conf.Options.MongoConnectMode = utils.VarMongoConnectModeSecondaryPreferred
	} else {
		if conf.Options.MongoConnectMode != utils.VarMongoConnectModePrimary &&
			conf.Options.MongoConnectMode != utils.VarMongoConnectModeSecondaryPreferred &&
			conf.Options.MongoConnectMode != utils.VarMongoConnectModeSecondary &&
			conf.Options.MongoConnectMode != utils.VarMongoConnectModeNearset &&
			conf.Options.MongoConnectMode != utils.VarMongoConnectModeStandalone {
			return fmt.Errorf("mongo_connect_mode should in" +
				" {primary, secondaryPreferred, secondary, nearest, standalone}")
		}
	}

	if conf.Options.IncrSyncMongoFetchMethod == utils.VarIncrSyncMongoFetchMethodChangeStream {
		if len(conf.Options.MongoSUrl) == 0 && len(conf.Options.MongoUrls) > 1 {
			return fmt.Errorf("mongo_s_url should be given if source is sharding and "+
				"incr_sync.mongo_fetch_method == %s", utils.VarIncrSyncMongoFetchMethodChangeStream)
		}
	}

	if conf.Options.CheckpointStorage == "" {
		conf.Options.CheckpointStorage = utils.VarCheckpointStorageDatabase
	} else if conf.Options.CheckpointStorage != utils.VarCheckpointStorageDatabase &&
		conf.Options.CheckpointStorage != utils.VarCheckpointStorageApi {
		return fmt.Errorf("checkpoint.storage should in {database, api}")
	}
	if conf.Options.CheckpointStorageUrl == "" {
		// do nothing here
	}
	if conf.Options.CheckpointStorageDb == "" {
		conf.Options.CheckpointStorageDb = utils.VarCheckpointStorageDbReplicaDefault
	}
	if conf.Options.CheckpointStorageCollection == "" {
		conf.Options.CheckpointStorageCollection = utils.VarCheckpointStorageCollectionDefault
	}
	if conf.Options.CheckpointStartPosition <= 0 {
		conf.Options.CheckpointStartPosition = 1
	}
	if conf.Options.CheckpointInterval <= 0 {
		conf.Options.CheckpointInterval = 5000 // ms
	}
	if err := checkMasterQuorumOptions(); err != nil {
		return err
	}

	// 2. full sync
	// Bound refill work even when document_batch_size is 1. Use 0 to disable
	// throttling instead of approximating unlimited throughput with a huge TPS.
	if conf.Options.FullSyncTPS < 0 || conf.Options.FullSyncTPS > 1_000_000 {
		return fmt.Errorf("full_sync.tps must be between 0 and 1000000 (0 disables throttling)")
	}
	if conf.Options.FullSyncReaderCollectionParallel <= 0 {
		conf.Options.FullSyncReaderCollectionParallel = 6
	}
	if conf.Options.FullSyncReaderWriteDocumentParallel <= 0 {
		conf.Options.FullSyncReaderWriteDocumentParallel = 8
	}
	if conf.Options.FullSyncReaderParallelThread <= 0 {
		conf.Options.FullSyncReaderParallelThread = 1
	} else if conf.Options.FullSyncReaderParallelThread > 128 {
		return fmt.Errorf("full_sync.reader.parallel_thread should <= 128")
	}
	if conf.Options.FullSyncReaderParallelIndex == "" {
		conf.Options.FullSyncReaderParallelIndex = "_id"
	}
	if conf.Options.FullSyncReaderSplitMaxChunkSize == 0 {
		conf.Options.FullSyncReaderSplitMaxChunkSize = 1024
	}
	if conf.Options.FullSyncReaderSplitMaxChunkSize < 1 {
		return fmt.Errorf("full_sync.reader.split_max_chunk_size should >= 1, " +
			"and for some minor versions, should be within [1, 1024]MB")
	}
	if conf.Options.FullSyncReaderDocumentBatchSize <= 0 {
		conf.Options.FullSyncReaderDocumentBatchSize = 128
	}
	if conf.Options.FullSyncReaderFetchBatchSize <= 0 {
		conf.Options.FullSyncReaderFetchBatchSize = 1024
	}
	if conf.Options.FullSyncCreateIndex == "" {
		conf.Options.FullSyncCreateIndex = utils.VarFullSyncCreateIndexBackground
	} else if conf.Options.FullSyncCreateIndex != utils.VarFullSyncCreateIndexNone &&
		conf.Options.FullSyncCreateIndex != utils.VarFullSyncCreateIndexForeground &&
		conf.Options.FullSyncCreateIndex != utils.VarFullSyncCreateIndexBackground {
		return fmt.Errorf("full_sync.create_index should in {none, foreground, background}")
	}
	if conf.Options.FullSyncReaderOplogStoreDiskMaxSize <= 0 {
		conf.Options.FullSyncReaderOplogStoreDiskMaxSize = 256000
	}

	// 3. incr sync
	if conf.Options.IncrSyncMongoFetchMethod == "" {
		conf.Options.IncrSyncMongoFetchMethod = utils.VarIncrSyncMongoFetchMethodOplog
	} else if conf.Options.IncrSyncMongoFetchMethod != utils.VarIncrSyncMongoFetchMethodOplog &&
		conf.Options.IncrSyncMongoFetchMethod != utils.VarIncrSyncMongoFetchMethodChangeStream {
		return fmt.Errorf("incr_sync.mongo_fetch_method should in {oplog, change_stream}")
	}
	if conf.Options.SyncMode == utils.VarSyncModeAll &&
		conf.Options.FullSyncReaderOplogStoreDisk &&
		conf.Options.IncrSyncMongoFetchMethod == utils.VarIncrSyncMongoFetchMethodChangeStream {
		return fmt.Errorf("full_sync.reader.oplog_store_disk currently supports incr_sync.mongo_fetch_method=oplog only")
	}
	if conf.Options.IncrSyncShardKey == "" {
		conf.Options.IncrSyncShardKey = utils.VarIncrSyncShardKeyCollection
	} else if conf.Options.IncrSyncShardKey != utils.VarIncrSyncShardKeyAuto &&
		conf.Options.IncrSyncShardKey != utils.VarIncrSyncShardKeyId &&
		conf.Options.IncrSyncShardKey != utils.VarIncrSyncShardKeyCollection {
		return fmt.Errorf("incr_sync.shard_key should in {auto, id, collection}")
	}
	if len(conf.Options.IncrSyncShardByObjectIdWhiteList) != 0 {
		if conf.Options.IncrSyncShardKey != utils.VarIncrSyncShardKeyCollection {
			return fmt.Errorf("incr_sync.shard_by_object_id_whitelist should only be set when" +
				" 'incr_sync.shard_key == collection'")
		}
	}
	// normalize tunnel before the worker/write_thread checks: write_thread only applies to
	// non-direct tunnels, so the effective tunnel (default direct) must be known here.
	if conf.Options.Tunnel == "" {
		conf.Options.Tunnel = utils.VarTunnelDirect
	} else if conf.Options.Tunnel != utils.VarTunnelDirect &&
		conf.Options.Tunnel != utils.VarTunnelRpc &&
		conf.Options.Tunnel != utils.VarTunnelTcp &&
		conf.Options.Tunnel != utils.VarTunnelFile &&
		conf.Options.Tunnel != utils.VarTunnelKafka &&
		conf.Options.Tunnel != utils.VarTunnelMock {
		return fmt.Errorf("incr_sync.tunnel in {direct, rpc, tcp, file, kafka, mock}")
	}
	if conf.Options.IncrSyncWorker == 0 {
		conf.Options.IncrSyncWorker = 8
	} else if conf.Options.IncrSyncWorker <= 0 || conf.Options.IncrSyncWorker > 256 {
		return fmt.Errorf("incr_sync.worker[%v] should in range [1, 256]", conf.Options.IncrSyncWorker)
	}
	if conf.Options.IncrSyncTunnelWriteThread == 0 {
		conf.Options.IncrSyncTunnelWriteThread = conf.Options.IncrSyncWorker
	} else if conf.Options.Tunnel != utils.VarTunnelDirect &&
		(conf.Options.IncrSyncTunnelWriteThread < 0 ||
			conf.Options.IncrSyncTunnelWriteThread%conf.Options.IncrSyncWorker != 0) {
		// write_thread sizes the kafka encoder pool (write_thread/worker per worker); the
		// direct tunnel never reads it, so only non-direct tunnels enforce the multiple.
		return fmt.Errorf("incr_sync.tunnel.write_thread[%d] must be a positive integer multiple of "+
			"incr_sync.worker[%d] when tunnel=%s; set incr_sync.tunnel.write_thread to %d (or another "+
			"multiple of %d), or remove it to default to incr_sync.worker",
			conf.Options.IncrSyncTunnelWriteThread, conf.Options.IncrSyncWorker, conf.Options.Tunnel,
			conf.Options.IncrSyncWorker, conf.Options.IncrSyncWorker)
	}
	if conf.Options.IncrSyncWorkerOplogCompressor == "" {
		conf.Options.IncrSyncWorkerOplogCompressor = utils.VarIncrSyncWorkerOplogCompressorNone
	} else if conf.Options.IncrSyncWorkerOplogCompressor != utils.VarIncrSyncWorkerOplogCompressorNone &&
		conf.Options.IncrSyncWorkerOplogCompressor != utils.VarIncrSyncWorkerOplogCompressorGzip &&
		conf.Options.IncrSyncWorkerOplogCompressor != utils.VarIncrSyncWorkerOplogCompressorZlib &&
		conf.Options.IncrSyncWorkerOplogCompressor != utils.VarIncrSyncWorkerOplogCompressorDeflate &&
		conf.Options.IncrSyncWorkerOplogCompressor != utils.VarIncrSyncWorkerOplogCompressorSnappy {
		return fmt.Errorf("incr_sync.worker.oplog_compressor in {none, gzip, zlib, deflate, snappy}")
	}
	if conf.Options.IncrSyncTargetDelay < 0 {
		conf.Options.IncrSyncTargetDelay = 0
	}
	if conf.Options.IncrSyncWorkerBatchQueueSize <= 0 {
		conf.Options.IncrSyncWorkerBatchQueueSize = 64
	}
	if conf.Options.IncrSyncAdaptiveBatchingMaxSize <= 0 {
		conf.Options.IncrSyncAdaptiveBatchingMaxSize = 1024
	}
	if conf.Options.IncrSyncFetcherBufferCapacity <= 0 {
		// to reduce memory consumption
		// conf.Options.IncrSyncFetcherBufferCapacity = 256
		conf.Options.IncrSyncFetcherBufferCapacity = 64
	}
	if conf.Options.IncrSyncFetcherBufferSizeThresholdInKB <= 0 {
		conf.Options.IncrSyncFetcherBufferSizeThresholdInKB = 512
	}
	if conf.Options.IncrSyncReaderFetchBatchSize <= 0 {
		conf.Options.IncrSyncReaderFetchBatchSize = 1024
	}
	if conf.Options.TunnelMessage == "" {
		conf.Options.TunnelMessage = utils.VarTunnelMessageRaw
	} else if conf.Options.TunnelMessage != utils.VarTunnelMessageRaw &&
		conf.Options.TunnelMessage != utils.VarTunnelMessageBson &&
		conf.Options.TunnelMessage != utils.VarTunnelMessageJson {
		return fmt.Errorf("incr_sync.tunnel.message in {raw, bson, json}")
	}
	if conf.Options.IncrSyncExecutor <= 0 {
		conf.Options.IncrSyncExecutor = 1
	}
	if conf.Options.IncrSyncConflictWriteTo == "" {
		conf.Options.IncrSyncConflictWriteTo = utils.VarIncrSyncConflictWriteToNone
	} else if conf.Options.IncrSyncConflictWriteTo != utils.VarIncrSyncConflictWriteToNone &&
		conf.Options.IncrSyncConflictWriteTo != utils.VarIncrSyncConflictWriteToDb &&
		conf.Options.IncrSyncConflictWriteTo != utils.VarIncrSyncConflictWriteToSdk {
		return fmt.Errorf("incr_sync.conflict_write_to in {none, db, sdk}")
	}
	if conf.Options.IncrSyncExecutorDupKeyStrategy == "" {
		conf.Options.IncrSyncExecutorDupKeyStrategy = utils.VarIncrSyncExecutorDupKeyStrategyIgnore
	} else if conf.Options.IncrSyncExecutorDupKeyStrategy != utils.VarIncrSyncExecutorDupKeyStrategyIgnore &&
		conf.Options.IncrSyncExecutorDupKeyStrategy != utils.VarIncrSyncExecutorDupKeyStrategyError &&
		conf.Options.IncrSyncExecutorDupKeyStrategy != utils.VarIncrSyncExecutorDupKeyStrategyDeleteAndRetry &&
		conf.Options.IncrSyncExecutorDupKeyStrategy != utils.VarIncrSyncExecutorDupKeyStrategySkip {
		return fmt.Errorf("incr_sync.executor.dup_key_strategy in {ignore, error, delete_and_retry, skip}")
	}
	if err := parseDupKeySkipRules(); err != nil {
		return err
	}
	if conf.Options.IncrSyncReaderBufferTime <= 0 {
		conf.Options.IncrSyncReaderBufferTime = 1
	}

	// special.target.db.flag opts the destination out of the MongoDB-only commands
	// DocumentDB rejects (#1041).
	if conf.Options.SpecialTargetDBFlag != "" &&
		conf.Options.SpecialTargetDBFlag != utils.VarSpecialTargetDBFlagDocumentDB {
		return fmt.Errorf("special.target.db.flag should be empty or 'documentdb'")
	}
	if conf.Options.IsDocumentDBTarget() && conf.Options.Tunnel != utils.VarTunnelDirect {
		return fmt.Errorf("special.target.db.flag = 'documentdb' requires tunnel = 'direct'")
	}

	/********************************/
	// set utils

	utils.AppDatabase = conf.Options.CheckpointStorageDb
	utils.APPConflictDatabase = fmt.Sprintf("%s_%s", utils.AppDatabase, "_conflict")
	filter.NsShouldBeIgnore[utils.AppDatabase+"."] = true
	filter.NsShouldBeIgnore[utils.APPConflictDatabase+"."] = true

	return nil
}

func parseDupKeySkipRules() error {
	ruleMap := make(map[string]map[string]struct{})
	for _, rule := range conf.Options.IncrSyncExecutorDupKeySkipRules {
		rule = strings.TrimSpace(rule)
		if rule == "" {
			continue
		}

		parts := strings.SplitN(rule, ":", 2)
		if len(parts) != 2 {
			return fmt.Errorf("incr_sync.executor.dup_key_skip_rules should be ns:index1,index2; got [%s]", rule)
		}

		ns := strings.TrimSpace(parts[0])
		if ns == "" || !strings.Contains(ns, ".") {
			return fmt.Errorf("incr_sync.executor.dup_key_skip_rules namespace should be db.collection; got [%s]", rule)
		}

		indexes := strings.Split(parts[1], ",")
		if len(indexes) == 0 {
			return fmt.Errorf("incr_sync.executor.dup_key_skip_rules index list is empty for [%s]", ns)
		}

		if _, ok := ruleMap[ns]; !ok {
			ruleMap[ns] = make(map[string]struct{})
		}
		for _, index := range indexes {
			index = strings.TrimSpace(index)
			if index == "" {
				return fmt.Errorf("incr_sync.executor.dup_key_skip_rules contains empty index for [%s]", ns)
			}
			ruleMap[ns][index] = struct{}{}
		}
	}

	if conf.Options.IncrSyncExecutorDupKeyStrategy == utils.VarIncrSyncExecutorDupKeyStrategySkip && len(ruleMap) == 0 {
		return fmt.Errorf("incr_sync.executor.dup_key_skip_rules must be set when incr_sync.executor.dup_key_strategy is skip")
	}

	conf.Options.IncrSyncExecutorDupKeySkipRulesMap = ruleMap
	return nil
}

// parseFieldLists parses full/incr field whitelist and blacklist (format:
// db.coll:f1,f2;db2.coll2:g1), validates them against filter.namespace.white and
// each other (per-ns whitelist/blacklist mutual exclusion, cross-phase mode
// consistency, full/incr field-set equality), then populates the generated maps.
func parseFieldLists() error {
	fullWL, err := parseFieldRules(conf.Options.FullSyncFieldWhitelist, "full_sync.field.whitelist", false)
	if err != nil {
		return err
	}
	incrWL, err := parseFieldRules(conf.Options.IncrSyncFieldWhitelist, "incr_sync.field.whitelist", false)
	if err != nil {
		return err
	}
	fullBL, err := parseFieldRules(conf.Options.FullSyncFieldBlacklist, "full_sync.field.blacklist", true)
	if err != nil {
		return err
	}
	incrBL, err := parseFieldRules(conf.Options.IncrSyncFieldBlacklist, "incr_sync.field.blacklist", true)
	if err != nil {
		return err
	}

	conf.Options.FullSyncFieldWhitelistMap = fullWL
	conf.Options.IncrSyncFieldWhitelistMap = incrWL
	conf.Options.FullSyncFieldBlacklistMap = fullBL
	conf.Options.IncrSyncFieldBlacklistMap = incrBL

	if len(fullWL) == 0 && len(incrWL) == 0 && len(fullBL) == 0 && len(incrBL) == 0 {
		return nil
	}

	if (len(incrWL) != 0 || len(incrBL) != 0) &&
		conf.Options.IncrSyncMongoFetchMethod != utils.VarIncrSyncMongoFetchMethodChangeStream {
		return fmt.Errorf("incr_sync.field.whitelist/blacklist requires incr_sync.mongo_fetch_method = %s",
			utils.VarIncrSyncMongoFetchMethodChangeStream)
	}

	if len(conf.Options.FilterNamespaceWhite) == 0 {
		return fmt.Errorf("field whitelist/blacklist requires filter.namespace.white to be set")
	}
	nsFilter := filter.NewNamespaceFilter(conf.Options.FilterNamespaceWhite, nil)
	notCovered := make([]string, 0)
	for _, m := range []map[string]map[string]struct{}{fullWL, incrWL, fullBL, incrBL} {
		for ns := range m {
			if nsFilter.FilterNs(ns) {
				notCovered = append(notCovered, ns)
			}
		}
	}
	if len(notCovered) != 0 {
		sort.Strings(notCovered)
		return fmt.Errorf("field whitelist/blacklist namespace(s) %v not covered by filter.namespace.white", notCovered)
	}

	// per-ns mode resolution: whitelist and blacklist are mutually exclusive, and
	// the full/incr phases must agree on the mode for a given ns.
	allNs := make(map[string]struct{})
	for _, m := range []map[string]map[string]struct{}{fullWL, incrWL, fullBL, incrBL} {
		for ns := range m {
			allNs[ns] = struct{}{}
		}
	}
	for ns := range allNs {
		_, fwl := fullWL[ns]
		_, fbl := fullBL[ns]
		_, iwl := incrWL[ns]
		_, ibl := incrBL[ns]
		switch {
		case fwl && fbl:
			return fmt.Errorf("ns[%s] set in both full_sync.field.whitelist and full_sync.field.blacklist", ns)
		case iwl && ibl:
			return fmt.Errorf("ns[%s] set in both incr_sync.field.whitelist and incr_sync.field.blacklist", ns)
		case fwl && ibl:
			return fmt.Errorf("ns[%s] mode conflict: full_sync.field.whitelist vs incr_sync.field.blacklist", ns)
		case fbl && iwl:
			return fmt.Errorf("ns[%s] mode conflict: full_sync.field.blacklist vs incr_sync.field.whitelist", ns)
		}
		if fwl && iwl && !fieldSetEqual(fullWL[ns], incrWL[ns]) {
			return fmt.Errorf("field whitelist mismatch for ns[%s]: full_sync=%v, incr_sync=%v",
				ns, sortedFieldSet(fullWL[ns]), sortedFieldSet(incrWL[ns]))
		}
		if fbl && ibl && !fieldSetEqual(fullBL[ns], incrBL[ns]) {
			return fmt.Errorf("field blacklist mismatch for ns[%s]: full_sync=%v, incr_sync=%v",
				ns, sortedFieldSet(fullBL[ns]), sortedFieldSet(incrBL[ns]))
		}
	}
	return nil
}

func parseFieldRules(rules []string, confName string, rejectId bool) (map[string]map[string]struct{}, error) {
	out := make(map[string]map[string]struct{})
	for _, rule := range rules {
		rule = strings.TrimSpace(rule)
		if rule == "" {
			continue
		}
		parts := strings.SplitN(rule, ":", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("%s should be db.collection:field1,field2; got [%s]", confName, rule)
		}
		ns := strings.TrimSpace(parts[0])
		if ns == "" || !strings.Contains(ns, ".") {
			return nil, fmt.Errorf("%s namespace should be db.collection; got [%s]", confName, rule)
		}
		if _, ok := out[ns]; !ok {
			out[ns] = make(map[string]struct{})
		}
		for _, field := range strings.Split(parts[1], ",") {
			field = strings.TrimSpace(field)
			if field == "" {
				return nil, fmt.Errorf("%s contains empty field for [%s]", confName, rule)
			}
			if strings.Contains(field, ".") {
				return nil, fmt.Errorf("%s does not support nested/dotted field [%s] in v1", confName, field)
			}
			if rejectId && field == "_id" {
				return nil, fmt.Errorf("%s cannot exclude _id (it is always kept); got [%s]", confName, rule)
			}
			out[ns][field] = struct{}{}
		}
	}
	return out, nil
}

func fieldSetEqual(a, b map[string]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

func sortedFieldSet(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func checkMasterQuorumOptions() error {
	if !conf.Options.MasterQuorum {
		return nil
	}
	if conf.Options.CheckpointStorage != utils.VarCheckpointStorageDatabase {
		return fmt.Errorf("context storage should set to 'database' while master election enabled")
	}
	if conf.Options.MasterQuorumElectionID == "" {
		return fmt.Errorf("master_quorum.election_id should be given while master election enabled")
	}
	if _, err := bson.ObjectIDFromHex(conf.Options.MasterQuorumElectionID); err != nil {
		return fmt.Errorf("master_quorum.election_id should be a valid ObjectID: %v", err)
	}
	return nil
}

func normalizeFilterOpTypes(opTypes []string) ([]string, error) {
	out := make([]string, 0, len(opTypes))
	for _, opType := range opTypes {
		opType = strings.TrimSpace(strings.ToLower(opType))
		if opType == "" {
			continue
		}
		if opType == "n" {
			return nil, fmt.Errorf("filter.op_types: unsupported op type %q; noop oplogs are already filtered by the built-in NoopFilter", opType)
		}
		if _, ok := validFilterOpTypes[opType]; !ok {
			return nil, fmt.Errorf("filter.op_types: unknown op type %q, must be one of %s", opType, validFilterOpTypesText)
		}
		out = append(out, opType)
	}
	return out, nil
}

// checkFieldListsShardKey rejects a field whitelist/blacklist that would exclude a
// source shard key. The shard key travels in every change-stream documentKey and is
// required by the full-sync orphan check, so projecting it out silently breaks
// incremental update/delete targeting and can panic the orphan filter (review #1066).
// It reads config.collections from the config server (or mongos); a replica-set source
// has no config.collections and is skipped.
func checkFieldListsShardKey() error {
	nsSet := make(map[string]struct{})
	for _, m := range []map[string]map[string]struct{}{
		conf.Options.FullSyncFieldWhitelistMap, conf.Options.IncrSyncFieldWhitelistMap,
		conf.Options.FullSyncFieldBlacklistMap, conf.Options.IncrSyncFieldBlacklistMap,
	} {
		for ns := range m {
			nsSet[ns] = struct{}{}
		}
	}
	if len(nsSet) == 0 {
		return nil
	}

	// A sharded source must be readable: fail closed if config.collections cannot be
	// read, otherwise a permission/network failure would silently skip the shard-key
	// protection. A replica-set source has no config.collections (empty cursor).
	sharded := conf.Options.MongoCsUrl != "" || conf.Options.MongoSUrl != "" || conf.Options.IsShardCluster()

	url := conf.Options.MongoCsUrl
	if url == "" {
		var err error
		if url, err = getSourceDbUrl(); err != nil {
			return nil
		}
	}
	conn, err := utils.NewMongoCommunityConnWithTLS(url, utils.VarMongoConnectModeSecondaryPreferred, true,
		utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, conf.Options.SourceTLSConfig())
	if err != nil {
		return fmt.Errorf("field whitelist/blacklist shard-key check: connect [%v] failed: %v",
			utils.BlockMongoUrlPassword(url, "***"), err)
	}
	defer conn.Close()

	type colSpec struct {
		Ns      string    `bson:"_id"`
		Key     *bson.Raw `bson:"key"`
		Dropped bool      `bson:"dropped"`
	}
	cur, err := conn.Client.Database("config").Collection("collections").Find(nil, bson.D{})
	if err != nil {
		if sharded {
			return fmt.Errorf("field whitelist/blacklist shard-key check: read config.collections failed: %v", err)
		}
		return nil // replica-set source: no config.collections, no shard key to protect
	}
	defer cur.Close(nil)

	nsShardKeys := make(map[string][]string)
	for cur.Next(nil) {
		var spec colSpec
		if err := bson.Unmarshal(cur.Current, &spec); err != nil {
			if sharded {
				return fmt.Errorf("field whitelist/blacklist shard-key check: parse config.collections doc failed: %v", err)
			}
			continue
		}
		if spec.Dropped || spec.Key == nil {
			continue
		}
		if _, want := nsSet[spec.Ns]; !want {
			continue
		}
		var keyDoc bson.D
		if err := bson.Unmarshal(*spec.Key, &keyDoc); err != nil {
			continue
		}
		keys := make([]string, 0, len(keyDoc))
		for _, e := range keyDoc {
			keys = append(keys, e.Key)
		}
		nsShardKeys[spec.Ns] = keys
	}
	if err := cur.Err(); err != nil && sharded {
		return fmt.Errorf("field whitelist/blacklist shard-key check: iterate config.collections failed: %v", err)
	}
	return validateFieldListShardKeys(nsShardKeys)
}

// validateFieldListShardKeys is the pure core of checkFieldListsShardKey: a whitelist
// must include every shard key field, and a blacklist must not contain any. Projection
// works on top-level fields, so a dotted shard key (a.b) is matched by its first
// component; _id is always preserved and never excluded.
func validateFieldListShardKeys(nsShardKeys map[string][]string) error {
	for ns, keys := range nsShardKeys {
		for _, key := range keys {
			top := key
			if i := strings.IndexByte(key, '.'); i >= 0 {
				top = key[:i]
			}
			if top == "_id" {
				continue // _id (and _id.*) is always kept by the projection
			}
			if wl, ok := conf.Options.FullSyncFieldWhitelistMap[ns]; ok {
				if _, in := wl[top]; !in {
					return fmt.Errorf("full_sync.field.whitelist for ns[%s] excludes shard key field[%s]; the source shard key must be synced", ns, key)
				}
			}
			if wl, ok := conf.Options.IncrSyncFieldWhitelistMap[ns]; ok {
				if _, in := wl[top]; !in {
					return fmt.Errorf("incr_sync.field.whitelist for ns[%s] excludes shard key field[%s]; the source shard key must be synced", ns, key)
				}
			}
			if bl, ok := conf.Options.FullSyncFieldBlacklistMap[ns]; ok {
				if _, in := bl[top]; in {
					return fmt.Errorf("full_sync.field.blacklist for ns[%s] excludes shard key field[%s]; the source shard key must be synced", ns, key)
				}
			}
			if bl, ok := conf.Options.IncrSyncFieldBlacklistMap[ns]; ok {
				if _, in := bl[top]; in {
					return fmt.Errorf("incr_sync.field.blacklist for ns[%s] excludes shard key field[%s]; the source shard key must be synced", ns, key)
				}
			}
		}
	}
	return nil
}

// checkFieldListsTimeseries rejects field-level projection on time-series collections.
// The required timeField (and metaField) cannot be projected out, and the target is
// created with the source's timeseries options, so the first write would fail. Fail
// fast before any target drop/create (review #1066 round 3).
func checkFieldListsTimeseries() error {
	nsSet := make(map[string]struct{})
	for _, m := range []map[string]map[string]struct{}{
		conf.Options.FullSyncFieldWhitelistMap, conf.Options.IncrSyncFieldWhitelistMap,
		conf.Options.FullSyncFieldBlacklistMap, conf.Options.IncrSyncFieldBlacklistMap,
	} {
		for ns := range m {
			nsSet[ns] = struct{}{}
		}
	}
	if len(nsSet) == 0 {
		return nil
	}
	// Scan the same source scope full sync reads (cmd/collector/collector.go builds
	// RealSourceFullSync as mongos when mongo_s_url is set, otherwise every mongo_urls
	// entry). An unsharded collection lives only on its database's primary shard, so
	// reading mongo_urls[0] alone misses a time-series collection on another shard and
	// the target would already be dropped by the time the first write failed.
	urls := conf.Options.MongoUrls
	if conf.Options.MongoSUrl != "" {
		urls = []string{conf.Options.MongoSUrl}
	}
	for _, url := range urls {
		if err := checkFieldListsTimeseriesOnSource(url, nsSet); err != nil {
			return err
		}
	}
	return nil
}

func checkFieldListsTimeseriesOnSource(url string, nsSet map[string]struct{}) error {
	conn, err := utils.NewMongoCommunityConnWithTLS(url, utils.VarMongoConnectModeSecondaryPreferred, true,
		utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, conf.Options.SourceTLSConfig())
	if err != nil {
		return fmt.Errorf("field whitelist/blacklist timeseries check: connect [%v] failed: %v",
			utils.BlockMongoUrlPassword(url, "***"), err)
	}
	defer conn.Close()
	for ns := range nsSet {
		n := utils.NewNS(ns)
		specs, err := conn.Client.Database(n.Database).ListCollectionSpecifications(nil,
			bson.D{{Key: "name", Value: n.Collection}})
		if err != nil {
			return fmt.Errorf("field whitelist/blacklist timeseries check: list collections [%v] failed: %v", ns, err)
		}
		for _, spec := range specs {
			if spec.Options == nil {
				continue
			}
			if ts, ok := spec.Options.Lookup("timeseries").DocumentOK(); ok && len(ts) > 0 {
				return fmt.Errorf("field whitelist/blacklist is not supported on time-series collection [%s]; "+
					"the required timeField/metaField cannot be projected out", ns)
			}
		}
	}
	return nil
}

func checkConnection() error {
	if err := checkTargetWriteConcern(); err != nil {
		return err
	}

	// check mongo_urls
	for _, mongo := range conf.Options.MongoUrls {
		conn, err := utils.NewMongoCommunityConnWithTLS(mongo, conf.Options.MongoConnectMode, true,
			utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, conf.Options.SourceTLSConfig())
		if err != nil {
			return fmt.Errorf("connect source mongodb[%v] failed[%v]",
				utils.BlockMongoUrlPassword(mongo, "***"), err)
		}
		conn.Close()
	}

	// check mongo_cs_url
	if conf.Options.MongoCsUrl != "" {
		conn, err := utils.NewMongoCommunityConnWithTLS(conf.Options.MongoCsUrl, utils.VarMongoConnectModeSecondaryPreferred,
			true, utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, conf.Options.SourceTLSConfig())
		if err != nil {
			return fmt.Errorf("connect config-server[%v] failed[%v]",
				utils.BlockMongoUrlPassword(conf.Options.MongoCsUrl, "***"), err)
		}
		conn.Close()
	}

	// DocumentDB rejects retryable writes before engine 8.0.2. Normalize before the
	// target is first contacted so every target connection sees the same URI.
	disableDocumentDBRetryWrites()

	// check tunnel address
	// no need to check target connection when debug flag set.
	if conf.Options.Tunnel == utils.VarTunnelDirect &&
		!conf.Options.FullSyncExecutorDebug &&
		!conf.Options.IncrSyncExecutorDebug {
		for i, mongo := range conf.Options.TunnelAddress {
			// Probe the target like the writer; standalone pins only the source connection.
			targetConn, err := utils.NewMongoCommunityConnWithTLS(mongo, utils.VarMongoConnectModePrimary, true,
				utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, conf.Options.TunnelTLSConfig())
			if err != nil {
				return fmt.Errorf("connect target tunnel mongodb[%v] failed[%v]",
					utils.BlockMongoUrlPassword(mongo, "***"), err)
			}

			// set target version
			if i == 0 {
				conf.Options.TargetDBVersion, _ = utils.GetDBVersion(targetConn)
			}
			modifiersOnly := targetConn.RequiresUpdateModifiers()
			targetConn.Close()
			if modifiersOnly && conf.Options.IncrSyncExecutorOverlapPreserveTargetOnTypeMismatch &&
				conf.Options.SyncMode != utils.VarSyncModeFull &&
				conf.Options.IncrSyncMongoFetchMethod == utils.VarIncrSyncMongoFetchMethodOplog {
				return fmt.Errorf("incr_sync.executor.overlap_preserve_target_on_type_mismatch requires update pipelines (MongoDB 4.2+) on target %d", i)
			}
		}
	}

	// set source version
	source, err := getSourceDbUrl()
	if err != nil {
		return err
	}

	sourceConn, err := utils.NewMongoCommunityConnWithTLS(source, utils.VarMongoConnectModeSecondaryPreferred, true,
		utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, conf.Options.SourceTLSConfig())
	if err != nil {
		return fmt.Errorf("connect source mongodb[%v] failed[%v]", utils.BlockMongoUrlPassword(source, "***"), err)
	}
	defer sourceConn.Close()
	// ignore error
	conf.Options.SourceDBVersion, _ = utils.GetDBVersion(sourceConn)
	if ok, err := utils.GetAndCompareVersion(sourceConn, utils.VarMongoVersion26,
		conf.Options.SourceDBVersion); err != nil {
		return err
	} else if !ok {
		return fmt.Errorf("source MongoDB version[%v] should >= 2.6.0", conf.Options.SourceDBVersion)
	}

	return nil
}

// disableDocumentDBRetryWrites turns retryable writes off on every URI that points
// at a DocumentDB target: the tunnel addresses, plus the checkpoint storage unless
// it is spelled exactly like one of the source URLs. The driver enables retryable
// writes by default and DocumentDB engines before 8.0.2 reject them with code 301
// (#1041).
//
// The checkpoint URL is excluded by matching the sources rather than the targets,
// so a target URI spelled differently from tunnel.address is still covered. A
// source URL spelled differently is normalized too, which is harmless: MongoDB
// accepts the option. An empty value is left alone because checkConflict defaults
// it to a source cluster afterwards.
func disableDocumentDBRetryWrites() {
	if !conf.Options.IsDocumentDBTarget() {
		return
	}
	for i, address := range conf.Options.TunnelAddress {
		conf.Options.TunnelAddress[i] = utils.DisableRetryWrites(address)
	}
	ckpt := conf.Options.CheckpointStorageUrl
	if ckpt == "" || ckpt == conf.Options.MongoSUrl {
		return
	}
	for _, source := range conf.Options.MongoUrls {
		if ckpt == source {
			return
		}
	}
	conf.Options.CheckpointStorageUrl = utils.DisableRetryWrites(ckpt)
}

func checkTargetWriteConcern() error {
	if conf.Options.Tunnel != utils.VarTunnelDirect {
		return nil
	}
	for i, target := range conf.Options.TunnelAddress {
		acknowledged, err := utils.MongoURIWriteConcernAcknowledged(target)
		if err != nil {
			return fmt.Errorf("invalid write concern in target tunnel.address[%d]: %s",
				i, utils.MongoURIValidationReason(err))
		}
		if !acknowledged {
			return fmt.Errorf("target tunnel.address[%d] uses an unacknowledged write concern (w=0); "+
				"MongoShake requires acknowledged target writes so checkpoints cannot pass unconfirmed data; "+
				"remove w=0 from the target URI or use w>=1 (for example w=majority)", i)
		}
	}
	return nil
}

func checkElectionWriteConcern() error {
	if !conf.Options.MasterQuorum || conf.Options.CheckpointStorage != utils.VarCheckpointStorageDatabase {
		return nil
	}
	acknowledged, err := utils.MongoURIWriteConcernAcknowledged(conf.Options.CheckpointStorageUrl)
	if err != nil {
		return fmt.Errorf("invalid write concern in checkpoint.storage.url: %s",
			utils.MongoURIValidationReason(err))
	}
	if !acknowledged {
		return fmt.Errorf("checkpoint.storage.url uses an unacknowledged write concern (w=0); " +
			"master_quorum election writes require acknowledged writes so a leader cannot announce promotion without persisting its heartbeat; " +
			"remove w=0 from checkpoint.storage.url or use w>=1 (for example w=majority)")
	}
	return nil
}

func checkConflict() error {
	/*****************************1. global settings******************************/
	// http_profile & system_profile
	monitorPorts := []struct {
		name string
		port int
	}{
		{name: "full_sync.http_port", port: conf.Options.FullSyncHTTPListenPort},
		{name: "incr_sync.http_port", port: conf.Options.IncrSyncHTTPListenPort},
		{name: "prom.http_port", port: conf.Options.PromHTTPListenPort},
		{name: "system_profile_port", port: conf.Options.SystemProfilePort},
	}
	usedPorts := make(map[int]string, len(monitorPorts))
	for _, item := range monitorPorts {
		name := item.name
		port := item.port
		if !utils.IsHTTPPortEnabled(port) {
			continue
		}
		if other, ok := usedPorts[port]; ok {
			return fmt.Errorf("%s should not equal to %s", name, other)
		}
		usedPorts[port] = name
	}

	conf.Options.SystemProfilePort = utils.MayBeRandom(conf.Options.SystemProfilePort)
	// check mongo_cs_url
	if conf.Options.MongoCsUrl == "" && len(conf.Options.MongoUrls) > 1 {
		return fmt.Errorf("mongo_cs_url be config server address when source MongoDB is sharding")
	}
	// set checkpoint.storage.url if empty
	if conf.Options.CheckpointStorageUrl == "" {
		if len(conf.Options.MongoUrls) == 1 {
			// replica-set
			conf.Options.CheckpointStorageUrl = conf.Options.MongoUrls[0]
		} else if len(conf.Options.MongoSUrl) > 0 {
			conf.Options.CheckpointStorageUrl = conf.Options.MongoSUrl
		} else {
			return fmt.Errorf("checkpoint.storage.url should be given when source is sharding")
		}
	}
	// avoid the typo of mongo urls
	if utils.HasDuplicated(conf.Options.MongoUrls) {
		return fmt.Errorf("mongo urls were duplicated")
	}
	// quorum
	if conf.Options.MasterQuorum && conf.Options.CheckpointStorage != utils.VarCheckpointStorageDatabase {
		return fmt.Errorf("context storage should set to 'database' while master election enabled")
	}
	if err := checkElectionWriteConcern(); err != nil {
		return err
	}
	// filter
	if len(conf.Options.FilterNamespaceBlack) != 0 && len(conf.Options.FilterNamespaceWhite) != 0 {
		return fmt.Errorf("at most one of {filter.namespace.black, filter.namespace.white} can be given")
	}
	// Validate here, before leader election: a standby otherwise waits as a
	// follower and only builds the filter after promotion, so a bad list would
	// surface as a failed failover rather than a rejected config.
	if err := filter.ValidateNamespaceEntries(conf.Options.FilterNamespaceWhite); err != nil {
		return fmt.Errorf("filter.namespace.white: %w", err)
	}
	if err := filter.ValidateNamespaceEntries(conf.Options.FilterNamespaceBlack); err != nil {
		return fmt.Errorf("filter.namespace.black: %w", err)
	}
	// filter - filter.pass.special.db
	if len(conf.Options.FilterPassSpecialDb) != 0 {
		// init ns
		filter.InitNs(conf.Options.FilterPassSpecialDb)
	}
	// field-level whitelist (parse + validate against filter.namespace.white)
	if err := parseFieldLists(); err != nil {
		return err
	}
	// reject excluding a source shard key (breaks incremental targeting / orphan check)
	if err := checkFieldListsShardKey(); err != nil {
		return err
	}
	// reject field-level projection on time-series collections (timeField required)
	if err := checkFieldListsTimeseries(); err != nil {
		return err
	}
	// special variable
	if conf.Options.SpecialSourceDBFlag != "" &&
		conf.Options.SpecialSourceDBFlag != utils.VarSpecialSourceDBFlagAliyunServerless {
		return fmt.Errorf("special.source.db.flag should be empty or 'aliyun_serverless'")
	}
	if conf.Options.SpecialSourceDBFlag == utils.VarSpecialSourceDBFlagAliyunServerless {
		if conf.Options.IncrSyncMongoFetchMethod != utils.VarIncrSyncMongoFetchMethodChangeStream {
			return fmt.Errorf("incr_sync.mongo_fetch_method must be 'change_stream' when " +
				"special.source.db.flag is set")
		}
	}

	/*****************************2. full sync******************************/

	/*****************************3. incr sync******************************/
	// set incr_sync.worker = shards number if source is sharding
	if len(conf.Options.MongoUrls) > 1 {
		if conf.Options.IncrSyncWorker != len(conf.Options.MongoUrls) &&
			conf.Options.IncrSyncMongoFetchMethod == utils.VarIncrSyncMongoFetchMethodOplog {
			// only change when incr_sync.mongo_fetch_method = oplog
			conf.Options.IncrSyncWorker = len(conf.Options.MongoUrls)
		}
		if conf.Options.FilterDDLEnable == true &&
			conf.Options.IncrSyncMongoFetchMethod == utils.VarIncrSyncMongoFetchMethodOplog {
			return fmt.Errorf("DDL is not support for sharding when incr_sync.mongo_fetch_method == 'oplog'")
		}
	}
	if conf.Options.Tunnel == utils.VarTunnelDirect &&
		conf.Options.IncrSyncWorkerOplogCompressor != utils.VarIncrSyncWorkerOplogCompressorNone {
		conf.Options.IncrSyncWorkerOplogCompressor = utils.VarIncrSyncWorkerOplogCompressorNone
	}
	if len(conf.Options.TunnelAddress) == 0 &&
		conf.Options.Tunnel != utils.VarTunnelMock {
		return fmt.Errorf("incr_sync.tunnel.address shouldn't be empty when incr_sync.tunnel != 'mock'")
	}
	if conf.Options.TunnelKafkaPartitionNumber <= 0 {
		conf.Options.TunnelKafkaPartitionNumber = 1
	} else if conf.Options.TunnelKafkaPartitionNumber > conf.Options.IncrSyncWorker {
		return fmt.Errorf("tunnel.kafka.partition[%v] number should <= incr_sync.worker number[%v]",
			conf.Options.TunnelKafkaPartitionNumber, conf.Options.IncrSyncWorker)
	}
	conf.Options.IncrSyncCollisionEnable = conf.Options.IncrSyncExecutor != 1
	if conf.Options.Tunnel != utils.VarTunnelDirect &&
		conf.Options.SyncMode != utils.VarSyncModeIncr {
		return fmt.Errorf("full sync only support when tunnel type == direct")
	}
	// check source mongodb version >= 4.0 when change stream enable
	if conf.Options.IncrSyncMongoFetchMethod == utils.VarIncrSyncMongoFetchMethodChangeStream {
		if conf.Options.MongoSUrl == "" && len(conf.Options.MongoUrls) > 1 {
			return fmt.Errorf("mongo_s_url should be given when source is sharding and fetch method is" +
				" change_stream")
		}

		source, err := getSourceDbUrl()
		if err != nil {
			return err
		}

		conn, err := utils.NewMongoCommunityConnWithTLS(source, utils.VarMongoConnectModeSecondaryPreferred, true,
			utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, conf.Options.SourceTLSConfig())
		if err != nil {
			return fmt.Errorf("connect source[%v] failed[%v]",
				utils.SafeMongoTargetForURL(source), err)
		}
		defer conn.Close()
		if isOk, err := utils.GetAndCompareVersion(conn, utils.VarMongoVersion401, conf.Options.SourceDBVersion); err != nil {
			return fmt.Errorf("compare source[%v] to %s failed[%v]", utils.SafeMongoTargetForURL(source), utils.VarMongoVersion401, err)
		} else if !isOk {
			return fmt.Errorf("source[%v] version should >= %s when incr_sync.mongo_fetch_method == %v",
				utils.SafeMongoTargetForURL(conf.Options.MongoUrls[0]), utils.VarMongoVersion401, utils.VarIncrSyncMongoFetchMethodChangeStream)
		}
	} else {
		// disable mongos if fetch method != 'change_stream'
		// conf.Options.MongoSUrl = ""
	}
	// set compressor to none when tunnel message is not 'raw'
	if conf.Options.TunnelMessage != utils.VarTunnelMessageRaw {
		if conf.Options.IncrSyncWorkerOplogCompressor != utils.VarIncrSyncWorkerOplogCompressorNone {
			conf.Options.IncrSyncWorkerOplogCompressor = utils.VarIncrSyncWorkerOplogCompressorNone
		}
	}
	// Disable oplog disk persistence unless full and incremental sync run together.
	if conf.Options.FullSyncReaderOplogStoreDisk {
		if conf.Options.SyncMode != utils.VarSyncModeAll {
			conf.Options.FullSyncReaderOplogStoreDisk = false
		}
	}
	// only enable 'incr_sync.change_stream.watch_full_document' when tunnel != direct.
	if conf.Options.IncrSyncChangeStreamWatchFullDocument {
		if conf.Options.Tunnel == utils.VarTunnelDirect {
			conf.Options.IncrSyncChangeStreamWatchFullDocument = false
		}
	}
	// set start position to 0 when sync_mode != "incr"
	if conf.Options.SyncMode != utils.VarSyncModeIncr {
		conf.Options.CheckpointStartPosition = 1
	}

	/*****************************4. inner variables******************************/
	if conf.Options.IncrSyncReaderDebug != utils.VarIncrSyncReaderDebugNone &&
		conf.Options.IncrSyncReaderDebug != utils.VarIncrSyncReaderDebugDiscard &&
		conf.Options.IncrSyncReaderDebug != utils.VarIncrSyncReaderDebugPrint {
		return fmt.Errorf("incr_sync.reader.debug[%v] invalid", conf.Options.IncrSyncReaderDebug)
	}

	return nil
}
