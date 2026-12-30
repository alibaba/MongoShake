package conf

import (
	"github.com/getlantern/deepcopy"

	utils "github.com/alibaba/MongoShake/v2/common"
)

type Configuration struct {
	// 0. version
	ConfVersion uint `config:"conf.version"` // do not modify the tag name

	// 1. global
	Id                                         string   `config:"id"`
	MasterQuorum                               bool     `config:"master_quorum"`
	MasterQuorumElectionID                     string   `config:"master_quorum.election_id"`
	FullSyncHTTPListenPort                     int      `config:"full_sync.http_port"`
	IncrSyncHTTPListenPort                     int      `config:"incr_sync.http_port"`
	PromHTTPListenPort                         int      `config:"prom.http_port"`
	SystemProfilePort                          int      `config:"system_profile_port"`
	LogLevel                                   string   `config:"log.level"`
	LogDirectory                               string   `config:"log.dir"`
	LogFileName                                string   `config:"log.file"`
	LogFlush                                   bool     `config:"log.flush"`
	LogMaxSizeMb                               int      `config:"log.max_size_mb"`
	LogMaxAge                                  int      `config:"log.max_age"`
	SyncMode                                   string   `config:"sync_mode"`
	MongoUrls                                  []string `config:"mongo_urls"`
	MongoCsUrl                                 string   `config:"mongo_cs_url"`
	MongoSUrl                                  string   `config:"mongo_s_url"`
	MongoSslRootCaFile                         string   `config:"mongo_ssl_root_ca_file"`     // add v2.6.2
	MongoSslClientCertFile                     string   `config:"mongo_ssl_client_cert_file"` // add v2.8.10
	MongoSslClientKeyFile                      string   `config:"mongo_ssl_client_key_file"`  // add v2.8.10
	MongoConnectMode                           string   `config:"mongo_connect_mode"`
	Tunnel                                     string   `config:"tunnel"`
	TunnelAddress                              []string `config:"tunnel.address"`
	TunnelMessage                              string   `config:"tunnel.message"`
	TunnelKafkaPartitionNumber                 int      `config:"tunnel.kafka.partition_number"`           // add v2.4.21
	TunnelKafkaSaslEnable                      bool     `config:"tunnel.kafka.sasl.enable"`                // add v2.8.7
	TunnelKafkaSaslAuth                        string   `config:"tunnel.kafka.sasl.auth"`                  // add v2.8.7
	TunnelKafkaSaslMechanism                   string   `config:"tunnel.kafka.sasl.mechanism"`             // add v2.8.7
	TunnelKafkaCompression                     string   `config:"tunnel.kafka.compression"`                // add v2.8.7
	TunnelKafkaVersion                         string   `config:"tunnel.kafka.version"`                    // add v2.8.9
	KafkaProducerMaxMessage                    int      `config:"tunnel.kafka.producer.max_message_bytes"` // add v2.8.7
	TunnelJsonFormat                           string   `config:"tunnel.json.format"`
	TunnelMongoSslRootCaFile                   string   `config:"tunnel.mongo_ssl_root_ca_file"`     // add v2.6.2
	TunnelMongoSslClientCertFile               string   `config:"tunnel.mongo_ssl_client_cert_file"` // add v2.8.10
	TunnelMongoSslClientKeyFile                string   `config:"tunnel.mongo_ssl_client_key_file"`  // add v2.8.10
	FilterOpTypes                              []string `config:"filter.op_types"`
	FilterNamespaceBlack                       []string `config:"filter.namespace.black"`
	FilterNamespaceWhite                       []string `config:"filter.namespace.white"`
	FilterPassSpecialDb                        []string `config:"filter.pass.special.db"`
	FilterDDLEnable                            bool     `config:"filter.ddl_enable"`
	FilterOplogGids                            bool     `config:"filter.oplog.gids"` // add v2.4.17
	CheckpointStorageUrl                       string   `config:"checkpoint.storage.url"`
	CheckpointStorageDb                        string   `config:"checkpoint.storage.db"`
	CheckpointStorageCollection                string   `config:"checkpoint.storage.collection"`
	CheckpointStorageUrlMongoSslRootCaFile     string   `config:"checkpoint.storage.url.mongo_ssl_root_ca_file"`     // add v2.6.2
	CheckpointStorageUrlMongoSslClientCertFile string   `config:"checkpoint.storage.url.mongo_ssl_client_cert_file"` // add v2.8.10
	CheckpointStorageUrlMongoSslClientKeyFile  string   `config:"checkpoint.storage.url.mongo_ssl_client_key_file"`  // add v2.8.10
	CheckpointStartPosition                    int64    `config:"checkpoint.start_position" type:"date"`
	TransformNamespace                         []string `config:"transform.namespace"`
	SpecialSourceDBFlag                        string   `config:"special.source.db.flag" type:"string"` // add v2.4.20
	SpecialTargetDBFlag                        string   `config:"special.target.db.flag" type:"string"` // add v2.8.10
	SkipNSShareKeyVerify                       []string `config:"skip.nsshardkey.verify"`               // add v2.8.2

	// 2. full sync
	FullSyncTPS                               int64    `config:"full_sync.tps"` // add v2.8.10
	FullSyncReaderCollectionParallel          int      `config:"full_sync.reader.collection_parallel"`
	FullSyncReaderWriteDocumentParallel       int      `config:"full_sync.reader.write_document_parallel"`
	FullSyncReaderDocumentBatchSize           int      `config:"full_sync.reader.document_batch_size"`
	FullSyncReaderFetchBatchSize              int      `config:"full_sync.reader.fetch_batch_size"`
	FullSyncReaderParallelThread              int      `config:"full_sync.reader.parallel_thread"`      // add v2.6.4
	FullSyncReaderParallelIndex               string   `config:"full_sync.reader.parallel_index"`       // add v2.6.4
	FullSyncReaderSplitMaxChunkSize           int      `config:"full_sync.reader.split_max_chunk_size"` // add v2.8.7
	FullSyncCollectionDrop                    bool     `config:"full_sync.collection_exist_drop"`
	FullSyncCreateIndex                       string   `config:"full_sync.create_index"`
	FullSyncReaderOplogStoreDisk              bool     `config:"full_sync.reader.oplog_store_disk"`
	FullSyncReaderOplogStoreDiskMaxSize       int64    `config:"full_sync.reader.oplog_store_disk_max_size"`
	FullSyncExecutorInsertOnDupUpdate         bool     `config:"full_sync.executor.insert_on_dup_update"`
	FullSyncExecutorFilterOrphanDocument      bool     `config:"full_sync.executor.filter.orphan_document"`
	FullSyncExecutorMajorityEnable            bool     `config:"full_sync.executor.majority_enable"`
	FullSyncDoNotShardDest                    bool     `config:"full_sync.do_not_shard_destination"`              // add v2.8.6
	FullSyncExecutorImmutableShardKeyFallback bool     `config:"full_sync.executor.immutable_shard_key_fallback"` // add v2.8.9
	FullSyncFieldWhitelist                    []string `config:"full_sync.field.whitelist"`                       // add field-level sync
	FullSyncFieldBlacklist                    []string `config:"full_sync.field.blacklist"`                       // add field-level blacklist

	// 3. incr sync
	IncrSyncLazyOplogParse                    bool     `config:"incr_sync.lazy_oplog_parse"` // add v2.8.9
	IncrSyncMongoFetchMethod                  string   `config:"incr_sync.mongo_fetch_method"`
	IncrSyncChangeStreamWatchFullDocument     bool     `config:"incr_sync.change_stream.watch_full_document"`
	IncrSyncReaderFetchBatchSize              int      `config:"incr_sync.reader.fetch_batch_size"`
	IncrSyncOplogGIDS                         []string `config:"incr_sync.oplog.gids"`
	IncrSyncShardKey                          string   `config:"incr_sync.shard_key"`
	IncrSyncShardByObjectIdWhiteList          []string `config:"incr_sync.shard_by_object_id_whitelist"`
	IncrSyncWorker                            int      `config:"incr_sync.worker"`
	IncrSyncTunnelWriteThread                 int      `config:"incr_sync.tunnel.write_thread"` // add v2.4.21
	IncrSyncTargetDelay                       int64    `config:"incr_sync.target_delay"`
	IncrSyncWorkerBatchQueueSize              uint64   `config:"incr_sync.worker.batch_queue_size"`
	IncrSyncAdaptiveBatchingMaxSize           int      `config:"incr_sync.adaptive.batching_max_size"`
	IncrSyncFetcherBufferCapacity             int      `config:"incr_sync.fetcher.buffer_capacity"`
	IncrSyncFetcherBufferSizeThresholdInKB    int      `config:"incr_sync.fetcher.buffer_size_threshold_in_kb"` // add v2.8.6
	IncrSyncBarrierOrderingEnable             bool     `config:"incr_sync.barrier.ordering_enable"`             // add v2.8.9
	IncrSyncExecutorUpsert                    bool     `config:"incr_sync.executor.upsert"`
	IncrSyncExecutorInsertOnDupUpdate         bool     `config:"incr_sync.executor.insert_on_dup_update"`
	IncrSyncExecutorDupKeyStrategy            string   `config:"incr_sync.executor.dup_key_strategy"`             // add v2.8.9
	IncrSyncExecutorDupKeySkipRules           []string `config:"incr_sync.executor.dup_key_skip_rules"`           // add v2.8.9
	IncrSyncExecutorImmutableShardKeyFallback bool     `config:"incr_sync.executor.immutable_shard_key_fallback"` // add v2.8.9
	IncrSyncConflictWriteTo                   string   `config:"incr_sync.conflict_write_to"`                     // remove "sdk" option since v2.4.21
	IncrSyncExecutorMajorityEnable            bool     `config:"incr_sync.executor.majority_enable"`
	IncrSyncBypassDocumentValidation          bool     `config:"incr_sync.executor.bypass_document_validation"` // add v2.8.7
	IncrSyncFieldWhitelist                    []string `config:"incr_sync.field.whitelist"`                     // add field-level sync
	IncrSyncFieldBlacklist                    []string `config:"incr_sync.field.blacklist"`                     // add field-level blacklist

	// Only for $v:2 subdiffs in a bounded overlap with an exclusively written target.
	IncrSyncExecutorOverlapPreserveTargetOnTypeMismatch bool `config:"incr_sync.executor.overlap_preserve_target_on_type_mismatch"` // add v2.8.10

	/*---------------------------------------------------------*/
	// inner variables, not open to user
	CheckpointStorage             string `config:"checkpoint.storage"`
	CheckpointInterval            int64  `config:"checkpoint.interval"`
	FullSyncExecutorDebug         bool   `config:"full_sync.executor.debug"`
	IncrSyncDBRef                 bool   `config:"incr_sync.dbref"`
	IncrSyncExecutor              int    `config:"incr_sync.executor"`
	IncrSyncExecutorDebug         bool   `config:"incr_sync.executor.debug"` // !ReplayerDurable
	IncrSyncReaderDebug           string `config:"incr_sync.reader.debug"`
	IncrSyncCollisionEnable       bool   `config:"incr_sync.collision_detection"`
	IncrSyncReaderBufferTime      uint   `config:"incr_sync.reader.buffer_time"`
	IncrSyncWorkerOplogCompressor string `config:"incr_sync.worker.oplog_compressor"` // not open to user since v2.4.21
	IncrSyncTunnelKafkaDebug      string `config:"incr_sync.tunnel.kafka.debug"`      // add v2.4.21, point to file name

	/*---------------------------------------------------------*/
	// generated variables
	Version                            string // version
	SourceDBVersion                    string
	TargetDBVersion                    string
	IncrSyncExecutorDupKeySkipRulesMap map[string]map[string]struct{}
	FullSyncFieldWhitelistMap          map[string]map[string]struct{} // ns -> top-level field set
	IncrSyncFieldWhitelistMap          map[string]map[string]struct{} // ns -> top-level field set
	FullSyncFieldBlacklistMap          map[string]map[string]struct{} // ns -> top-level field set to exclude
	IncrSyncFieldBlacklistMap          map[string]map[string]struct{} // ns -> top-level field set to exclude
	sourceTLSState                     tlsRoleState
	tunnelTLSState                     tlsRoleState
	checkpointTLSState                 tlsRoleState

	/*---------------------------------------------------------*/
	// deprecate variables
	IncrSyncTunnel        string   `config:"incr_sync.tunnel"`         // deprecate since v2.4.1
	IncrSyncTunnelAddress []string `config:"incr_sync.tunnel.address"` // deprecate since v2.4.1
	IncrSyncTunnelMessage string   `config:"incr_sync.tunnel.message"` // deprecate since v2.4.1
	HTTPListenPort        int      `config:"http_profile"`             // deprecate since v2.4.1
	SystemProfile         int      `config:"system_profile"`           // deprecate since v2.4.1

	/*---------------------------------------------------------*/
	// removed variables
	// FullSyncReaderReadDocumentCount      uint64 `config:"full_sync.reader.read_document_count"` // remove since v2.6.4
}

func (configuration *Configuration) IsShardCluster() bool {
	return len(configuration.MongoUrls) > 1
}

// CheckpointStorageRootCAFile returns the CA bundle matching the endpoint
// checkpoint.storage.url actually points at. A configured checkpoint CA always
// wins. When the checkpoint URL points at a source endpoint (explicitly, with
// extra connection options, or because SanitizeOptions defaulted it), the
// source CA applies instead.
func (configuration *Configuration) CheckpointStorageRootCAFile() string {
	if configuration.CheckpointStorageUrlMongoSslRootCaFile != "" {
		return configuration.CheckpointStorageUrlMongoSslRootCaFile
	}
	if checkpointURL, ok := configuration.effectiveCheckpointStorageURL(); ok &&
		configuration.checkpointURLIsSource(checkpointURL) {
		return configuration.MongoSslRootCaFile
	}
	return ""
}

func (configuration *Configuration) checkpointStorageUrlIsSource() bool {
	checkpointURL, ok := configuration.effectiveCheckpointStorageURL()
	return ok && configuration.checkpointURLIsSource(checkpointURL)
}

func (configuration *Configuration) checkpointURLIsSource(checkpointURL string) bool {
	if checkpointURL == "" {
		return false
	}
	if configuration.MongoSUrl != "" && sameMongoEndpoint(checkpointURL, configuration.MongoSUrl) {
		return true
	}
	for _, url := range configuration.MongoUrls {
		if sameMongoEndpoint(checkpointURL, url) {
			return true
		}
	}
	return false
}

func sameMongoEndpoint(a, b string) bool {
	if a == b {
		return true
	}
	aHosts, aOK := utils.MongoEndpointHosts(a)
	bHosts, bOK := utils.MongoEndpointHosts(b)
	if !aOK || !bOK || len(aHosts) != len(bHosts) {
		return false
	}
	for i := range aHosts {
		if aHosts[i] != bHosts[i] {
			return false
		}
	}
	return true
}

// IsDocumentDBTarget reports whether the destination is Amazon DocumentDB rather
// than MongoDB. DocumentDB only emulates the MongoDB API and rejects applyOps,
// the listCollections "type" filter and retryable writes, so the target-side
// paths have to avoid them (#1041).
func (configuration *Configuration) IsDocumentDBTarget() bool {
	return configuration.SpecialTargetDBFlag == utils.VarSpecialTargetDBFlagDocumentDB
}

// Seed defaults before ConfigLoader.Load so an explicit false remains false.
var Options = DefaultConfiguration()

func DefaultConfiguration() Configuration {
	return Configuration{IncrSyncLazyOplogParse: true}
}

func GetSafeOptions() Configuration {
	polish := new(Configuration)
	_ = deepcopy.Copy(polish, &Options)

	// modify mongo_urls
	for i := range Options.MongoUrls {
		polish.MongoUrls[i] = utils.BlockMongoUrlPassword(Options.MongoUrls[i], "***")
	}
	// modify mongo_cs_url
	polish.MongoCsUrl = utils.BlockMongoUrlPassword(Options.MongoCsUrl, "***")
	// modify mongo_s_url
	polish.MongoSUrl = utils.BlockMongoUrlPassword(Options.MongoSUrl, "***")
	// modify tunnel.address
	for i := range Options.TunnelAddress {
		polish.TunnelAddress[i] = utils.BlockMongoUrlPassword(Options.TunnelAddress[i], "***")
	}
	for i := range Options.IncrSyncTunnelAddress {
		polish.IncrSyncTunnelAddress[i] = utils.BlockMongoUrlPassword(Options.IncrSyncTunnelAddress[i], "***")
	}
	polish.TunnelKafkaSaslAuth = utils.BlockMongoUrlPassword(Options.TunnelKafkaSaslAuth, "***")
	// modify storage url
	polish.CheckpointStorageUrl = utils.BlockMongoUrlPassword(Options.CheckpointStorageUrl, "***")
	// hide configured client certificate/key paths in safe output
	polish.MongoSslClientCertFile = maskOptionPath(Options.MongoSslClientCertFile)
	polish.MongoSslClientKeyFile = maskOptionPath(Options.MongoSslClientKeyFile)
	polish.TunnelMongoSslClientCertFile = maskOptionPath(Options.TunnelMongoSslClientCertFile)
	polish.TunnelMongoSslClientKeyFile = maskOptionPath(Options.TunnelMongoSslClientKeyFile)
	polish.CheckpointStorageUrlMongoSslClientCertFile = maskOptionPath(Options.CheckpointStorageUrlMongoSslClientCertFile)
	polish.CheckpointStorageUrlMongoSslClientKeyFile = maskOptionPath(Options.CheckpointStorageUrlMongoSslClientKeyFile)

	return *polish
}

func maskOptionPath(value string) string {
	if value == "" {
		return ""
	}
	return "***"
}
