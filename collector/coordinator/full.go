package coordinator

import (
	"fmt"
	"math"
	"sync"

	nimo "github.com/gugemichael/nimo4go"
	"go.mongodb.org/mongo-driver/v2/bson"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	"github.com/alibaba/MongoShake/v2/collector/docsyncer"
	"github.com/alibaba/MongoShake/v2/collector/filter"
	"github.com/alibaba/MongoShake/v2/collector/transform"
	utils "github.com/alibaba/MongoShake/v2/common"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
	"github.com/alibaba/MongoShake/v2/sharding"
)

func validateFullSyncWithIncrTimeSeries(syncMode string, targetViewless bool, tsNamespaces []utils.NS) error {
	if syncMode != utils.VarSyncModeAll || !targetViewless || len(tsNamespaces) == 0 {
		return nil
	}
	names := make([]string, 0, len(tsNamespaces))
	for _, ns := range tsNamespaces {
		names = append(names, ns.Str())
	}
	return fmt.Errorf("sync_mode=all cannot safely sync time-series collections %v to a viewless target: "+
		"full sync copies logical measurements while incremental replay writes physical bucket "+
		"documents, which can duplicate measurements because target bucket _ids differ; "+
		"use sync_mode=full or exclude time-series collections", names)
}

func fetchChunkMap(isSharding bool) (sharding.ShardingChunkMap, error) {
	// return directly if source is replica set or fetch method is change stream
	if !isSharding || conf.Options.IncrSyncMongoFetchMethod == utils.VarIncrSyncMongoFetchMethodChangeStream {
		return nil, nil
	}

	ok, err := sharding.GetBalancerStatusByUrl(conf.Options.MongoCsUrl)
	if err != nil {
		return nil, fmt.Errorf("obtain balance status from mongo_cs_url=%s error. %v",
			utils.SafeMongoTargetForURL(conf.Options.MongoCsUrl), err)
	}
	if ok {
		return nil, fmt.Errorf("source mongodb sharding need to stop balancer when document replication occur")
	}

	// enable filter orphan document
	if conf.Options.FullSyncExecutorFilterOrphanDocument {
		l.Logger.Infof("begin to get chunk map from config.chunks of source mongodb sharding")
		return sharding.GetChunkMapByUrl(conf.Options.MongoCsUrl)
	}

	return nil, nil
}

func getTimestampMap(sources []*utils.MongoSource, tlsConfig utils.MongoTLSConfig) (map[string]utils.TimestampNode, error) {
	// no need to fetch if sync mode is full only
	if conf.Options.SyncMode == utils.VarSyncModeFull {
		return nil, nil
	}

	var ckptMap map[string]utils.TimestampNode
	var err error

	ckptMap, _, _, _, _, err = utils.GetAllTimestampWithTLS(sources, conf.Options.MongoConnectMode, tlsConfig)
	if err != nil {
		return nil, fmt.Errorf("fetch source all timestamp failed: %v", err)
	}

	return ckptMap, nil
}

func (coordinator *ReplicationCoordinator) startDocumentReplication() (err error) {
	defer utils.GlobalDupKeyLog.Flush()
	utils.SetMongoShakeSyncStage(conf.Options.Id, utils.TypeFull)
	utils.SetMongoShakeSyncState(conf.Options.Id, utils.TypeFull, utils.SyncStateRunning)
	defer func() {
		if r := recover(); r != nil {
			utils.SetMongoShakeSyncState(conf.Options.Id, utils.TypeFull, utils.SyncStateError)
			panic(r)
		}
		if err != nil {
			utils.SetMongoShakeSyncState(conf.Options.Id, utils.TypeFull, utils.SyncStateError)
		}
	}()

	fromIsSharding := coordinator.SourceIsSharding()

	var shardingChunkMap sharding.ShardingChunkMap
	// init orphan sharding chunk map if source is mongod(get data directly from mongod)
	if fromIsSharding && coordinator.MongoS == nil {
		l.Logger.Infof("source is mongod, need to fetching chunk map")
		shardingChunkMap, err = fetchChunkMap(fromIsSharding)
		if err != nil {
			l.Logger.Criticalf("fetch chunk map failed[%v]", err)
			return err
		}
	} else {
		l.Logger.Infof("source is replica or mongos, no need to fetching chunk map")
		// surface a clear warning when full_sync.executor.filter.orphan_document=true is
		// configured but cannot take effect: in mongos mode the orphan filter has no
		// way to attribute a fetched doc to a specific shard, so silently dropping the
		// option (the previous behavior) gives users the impression it was applied.
		if fromIsSharding && coordinator.MongoS != nil &&
			conf.Options.FullSyncExecutorFilterOrphanDocument {
			l.Logger.Warnf("full_sync.executor.filter.orphan_document=true is set but " +
				"source is mongos (mongo_s_url configured); the orphan filter will NOT take " +
				"effect because docs read via mongos are not tagged with their origin shard. " +
				"To enable orphan filtering, drop mongo_s_url and use mongo_urls (mongod direct) " +
				"plus mongo_cs_url, or run cleanupOrphaned on the source cluster before full sync.")
		}
	}

	filterList := filter.NewDocFilterList()
	// get all namespace need to sync
	nsSet, _, err := utils.GetAllNamespaceWithTLS(coordinator.RealSourceFullSync, filterList.IterateFilter,
		conf.Options.SourceTLSConfig())
	if err != nil {
		return err
	}
	l.Logger.Infof("all namespace: %v", nsSet)

	// init ckptMap with source of full sync, no matter mongod or mongos
	var ckptMap map[string]utils.TimestampNode
	if conf.Options.SpecialSourceDBFlag != utils.VarSpecialSourceDBFlagAliyunServerless &&
		(len(coordinator.RealSourceFullSync) > 0) {
		// get current newest timestamp
		ckptMap, err = getTimestampMap(coordinator.RealSourceFullSync, conf.Options.SourceTLSConfig())
		if err != nil {
			return err
		}
	}

	// create target client
	toUrl := conf.Options.TunnelAddress[0]
	var toConn *utils.MongoCommunityConn
	if !conf.Options.FullSyncExecutorDebug {
		if toConn, err = utils.NewMongoCommunityConnWithTLS(toUrl, utils.VarMongoConnectModePrimary, true,
			utils.ReadWriteConcernLocal, utils.ReadWriteConcernDefault, conf.Options.TunnelTLSConfig()); err != nil {
			return err
		}
		defer toConn.Close()
	}

	// Full+incremental sync of viewless time-series collections is unsafe:
	// full sync copies logical measurements (the target re-buckets them), while
	// incremental replay writes physical bucket documents whose source _ids do
	// not match the target buckets. Reject this combination before touching the
	// target.
	if !conf.Options.FullSyncExecutorDebug && conf.Options.SyncMode == utils.VarSyncModeAll && toConn != nil {
		tsNamespaces, err := docsyncer.TimeSeriesNamespacesInScope(
			coordinator.RealSourceFullSync, nsSet, conf.Options.SourceTLSConfig())
		if err != nil {
			return err
		}
		if len(tsNamespaces) > 0 {
			viewless, err := docsyncer.TargetUsesViewlessTimeSeries(toConn)
			if err != nil {
				return err
			}
			if err := validateFullSyncWithIncrTimeSeries(conf.Options.SyncMode, viewless, tsNamespaces); err != nil {
				return err
			}
		}
	}

	// create namespace transform
	trans := transform.NewNamespaceTransform(conf.Options.TransformNamespace)

	// drop target collection if possible
	if err := docsyncer.StartDropDestCollection(nsSet, toConn, trans); err != nil {
		return err
	}

	// recreate time-series and capped collections with the source's options before
	// index sync or any data write, both of which would otherwise implicitly
	// create an ordinary collection on the target (#993, #995)
	if err := docsyncer.StartCreateDestSpecialCollections(coordinator.RealSourceFullSync, nsSet,
		toConn, trans, conf.Options.SourceTLSConfig()); err != nil {
		return err
	}

	// enable shard if sharding -> sharding
	shardingSync := docsyncer.IsShardingToSharding(fromIsSharding, toConn)
	if shardingSync {
		var connString string
		if len(conf.Options.MongoSUrl) > 0 {
			connString = conf.Options.MongoSUrl
		} else {
			connString = conf.Options.MongoCsUrl
		}
		if err := docsyncer.StartNamespaceSpecSyncForSharding(connString, toConn, trans); err != nil {
			return err
		}
	}

	// fetch all indexes
	var indexMap map[utils.NS][]bson.D
	if conf.Options.FullSyncCreateIndex != utils.VarFullSyncCreateIndexNone {
		if indexMap, err = fetchIndexes(coordinator.RealSourceFullSync, filterList.IterateFilter); err != nil {
			return fmt.Errorf("fetch index failed[%v]", err)
		}

		// print
		l.Logger.Infof("index list below: ----------")
		for ns, index := range indexMap {
			// l.Logger.Infof("collection[%v] -> %s", ns, utils.MarshalStruct(index))
			l.Logger.Infof("collection[%v] -> %v", ns, index)
		}
		l.Logger.Infof("index list above: ----------")

		if conf.Options.FullSyncCreateIndex == utils.VarFullSyncCreateIndexBackground {
			if err := docsyncer.StartIndexSync(indexMap, toUrl, trans, true); err != nil {
				return fmt.Errorf("create background index failed[%v]", err)
			}
		}
	}

	// global qps limit, all dbSyncer share only 1 Qos
	utils.FullSentinelOptions.TPS = conf.Options.FullSyncTPS
	qos := utils.StartQoS(conf.Options.FullSyncTPS, int64(conf.Options.FullSyncReaderDocumentBatchSize), &utils.FullSentinelOptions.TPS)

	// start sync each db
	var wg sync.WaitGroup
	var replError error
	for i, src := range coordinator.RealSourceFullSync {
		var orphanFilter *filter.OrphanFilter
		if conf.Options.FullSyncExecutorFilterOrphanDocument && shardingChunkMap != nil {
			dbChunkMap := make(sharding.DBChunkMap)
			if chunkMap, ok := shardingChunkMap[src.ReplicaName]; ok {
				dbChunkMap = chunkMap
			} else {
				l.Logger.Warnf("document syncer %v has no chunk map", src.ReplicaName)
			}
			orphanFilter = filter.NewOrphanFilter(src.ReplicaName, dbChunkMap)
		}

		dbSyncer := docsyncer.NewDBSyncer(i, src.URL, src.ReplicaName, toUrl, trans, orphanFilter, qos, fromIsSharding)
		dbSyncer.Init()
		l.Logger.Infof("document syncer-%d do replication for url=%v",
			i, utils.BlockMongoUrlPassword(src.URL, "***"))

		wg.Add(1)
		nimo.GoRoutine(func() {
			defer wg.Done()
			if err := dbSyncer.Start(); err != nil {
				l.Logger.Criticalf("document replication for url=%v failed. %v",
					utils.BlockMongoUrlPassword(src.URL, "***"), err)
				replError = err
			}
			dbSyncer.Close()
		})
	}

	// start http server.
	if utils.IsHTTPPortEnabled(conf.Options.FullSyncHTTPListenPort) {
		nimo.GoRoutine(func() {
			// before starting, we must register all interface
			if err := utils.FullSyncHttpApi.Listen(); err != nil {
				l.Logger.Criticalf("start full sync server with port[%v] failed: %v",
					conf.Options.FullSyncHTTPListenPort, err)
			}
		})
	} else {
		l.Logger.Infof("full sync http api disabled. port[%v]", conf.Options.FullSyncHTTPListenPort)
	}

	// wait all db finished
	wg.Wait()
	if replError != nil {
		utils.SetMongoShakeSyncState(conf.Options.Id, utils.TypeFull, utils.SyncStateError)
		return replError
	}

	// create index if == foreground
	if conf.Options.FullSyncCreateIndex == utils.VarFullSyncCreateIndexForeground {
		if err := docsyncer.StartIndexSync(indexMap, toUrl, trans, false); err != nil {
			return fmt.Errorf("create foreground index failed[%v]", err)
		}
	}

	// update checkpoint after full sync
	// do not update checkpoint when source is "aliyun_serverless"
	if conf.Options.SyncMode != utils.VarSyncModeFull &&
		conf.Options.SpecialSourceDBFlag != utils.VarSpecialSourceDBFlagAliyunServerless {
		// need merge to one when from mongos and fetch_method=="change_stream"
		if coordinator.MongoS != nil &&
			conf.Options.IncrSyncMongoFetchMethod == utils.VarIncrSyncMongoFetchMethodChangeStream {
			var smallestNew int64 = math.MaxInt64
			for _, val := range ckptMap {
				if smallestNew > val.Newest {
					smallestNew = val.Newest
				}
			}
			ckptMap = map[string]utils.TimestampNode{
				coordinator.MongoS.ReplicaName: {
					Newest: smallestNew,
				},
			}
		}

		l.Logger.Infof("try to set checkpoint with map[%v]", ckptMap)
		if err := docsyncer.Checkpoint(ckptMap); err != nil {
			return err
		}
	}

	l.Logger.Infof("document syncer sync end")
	utils.SetMongoShakeSyncState(conf.Options.Id, utils.TypeFull, utils.SyncStateDone)
	return nil
}

func (coordinator *ReplicationCoordinator) SourceIsSharding() bool {
	if conf.Options.IncrSyncMongoFetchMethod == utils.VarIncrSyncMongoFetchMethodChangeStream {
		return coordinator.MongoS != nil
	} else {
		return len(conf.Options.MongoUrls) > 1
	}
}
