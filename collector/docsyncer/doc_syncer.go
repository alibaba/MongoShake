package docsyncer

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	nimo "github.com/gugemichael/nimo4go"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/alibaba/MongoShake/v2/collector/ckpt"
	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	"github.com/alibaba/MongoShake/v2/collector/filter"
	"github.com/alibaba/MongoShake/v2/collector/transform"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

const (
	MaxBufferByteSize = 12 * 1024 * 1024
)

func IsShardingToSharding(fromIsSharding bool, toConn *utils.MongoCommunityConn) bool {
	if conf.Options.FullSyncExecutorDebug {
		l.Logger.Infof("full_sync.executor.debug set, no need to check IsShardingToSharding")
		return false
	}

	if conf.Options.FullSyncDoNotShardDest {
		l.Logger.Infof("full_sync.do_not_shard_destination set, no need to check IsShardingToSharding")
		return false
	}

	var source, target string
	if fromIsSharding {
		source = "sharding"
	} else {
		source = "replica"
	}

	err := toConn.Client.Database("config").Collection("version").FindOne(nil, bson.M{}).Err()
	if err != nil {
		target = "replica"
	} else {
		target = "sharding"
	}

	l.Logger.Infof("replication from [%s] to [%s]", source, target)
	if source == "sharding" && target == "sharding" {
		return true
	}
	return false
}

func in(target string, strArray []string) bool {
	sort.Strings(strArray)
	index := sort.SearchStrings(strArray, target)
	if index < len(strArray) && strArray[index] == target {
		return true
	}
	return false
}

// destListCollectionFilter builds the listCollections filter used against the
// target. DocumentDB rejects the "type" key in that filter outright (#1041). The
// filter exists to keep views out of the *source* enumeration; here it only decides
// whether to warn about a namespace that already exists, so listing every
// collection is both accepted by DocumentDB and no less correct.
func destListCollectionFilter(toConn *utils.MongoCommunityConn) bson.M {
	if conf.Options.IsDocumentDBTarget() {
		return bson.M{}
	}
	return utils.GetListCollectionQueryCondition(toConn)
}

func StartDropDestCollection(nsSet map[utils.NS]struct{}, toConn *utils.MongoCommunityConn,
	nsTrans *transform.NamespaceTransform) error {
	if conf.Options.FullSyncExecutorDebug {
		l.Logger.Infof("full_sync.executor.debug set, no need to drop collection")
		return nil
	}

	for ns := range nsSet {
		toNS := utils.NewNS(nsTrans.Transform(ns.Str()))
		if !conf.Options.FullSyncCollectionDrop {
			// do not drop
			colNames, err := toConn.Client.Database(toNS.Database).ListCollectionNames(nil,
				destListCollectionFilter(toConn))
			if err != nil {
				l.Logger.Criticalf("Get collection names of db %v of dest mongodb failed. %v", toNS.Database, err)
				return err
			}

			// judge whether toNs exists
			for _, colName := range colNames {
				if colName == toNS.Collection {
					l.Logger.Warnf("ns %v to be synced already exists in dest mongodb", toNS)
					break
				}
			}
		} else {
			// need drop
			err := toConn.Client.Database(toNS.Database).Collection(toNS.Collection).Drop(nil)
			if err != nil && err.Error() != "ns not found" {
				l.Logger.Criticalf("Drop collection ns %v of dest mongodb failed. %v", toNS, err)
				return errors.New(fmt.Sprintf("Drop collection ns %v of dest mongodb failed. %v", toNS, err))
			}
		}
	}
	return nil
}

// specialCollectionKind labels the collection kinds whose creation options full
// sync has to replay on the target. Both are invisible to the write path: an
// implicitly created collection is an ordinary one, so the source's properties
// are lost without any error being raised.
type specialCollectionKind string

const (
	kindTimeSeries specialCollectionKind = "time-series"
	kindCapped     specialCollectionKind = "capped"
)

// destCollectionSpec carries one collection's creation options exactly as the
// source reports them, so they can be replayed on the target verbatim.
type destCollectionSpec struct {
	name    string
	kind    specialCollectionKind
	options bson.M
}

// matchesTarget reports whether an existing target collection already has the
// properties this spec stands for, and so must be left alone.
func (spec destCollectionSpec) matchesTarget(docType string, docOptions bson.M) bool {
	if spec.kind == kindTimeSeries {
		return docType == "timeseries"
	}
	if capped, ok := docOptions["capped"].(bool); ok {
		return capped
	}
	return false
}

// mismatchMessage explains why an existing target collection cannot be given the
// source's properties. Neither kind can be added in place, and dropping the
// user's data here would be destructive, so both are reported rather than fixed.
func (spec destCollectionSpec) mismatchMessage(toNS utils.NS, docType string) string {
	if spec.kind == kindTimeSeries {
		return fmt.Sprintf("collection %v already exists in dest mongodb as type[%v] while the source is "+
			"a time-series collection. Its time-series properties cannot be added in place, so it keeps "+
			"an _id_ unique index the source does not have and reruns will fail with E11000. Drop it and "+
			"rerun, or set full_sync.collection_exist_drop = true", toNS, docType)
	}
	// collMod's convertToCapped is gone from the server: MongoDB 7.0 rejects it
	// with "BSON field 'collMod.convertToCapped' is an unknown field"
	return fmt.Sprintf("collection %v already exists in dest mongodb as type[%v] while the source is "+
		"a capped collection. Capped properties cannot be added to an existing collection, so the "+
		"target will keep growing where the source wraps around. Drop it and rerun, or set "+
		"full_sync.collection_exist_drop = true", toNS, docType)
}

// StartCreateDestSpecialCollections creates the target's time-series (#993) and
// capped (#995) collections before anything else touches them.
//
// Ordering matters: createIndex on a missing collection implicitly creates an
// ordinary one, and so does the first inserted document. Either silently drops
// the source's properties. For a time-series collection that leaves the target
// with an _id_ unique index the source does not have, so every rerun then fails
// with E11000. For a capped collection it leaves an unbounded target: the source
// wraps around at size/max while the target keeps every document forever, which
// fills the disk and is what makes the two sides report different counts. This
// must therefore run after the optional drop and before index sync and data sync.
func StartCreateDestSpecialCollections(sources []*utils.MongoSource, nsSet map[utils.NS]struct{},
	toConn *utils.MongoCommunityConn, nsTrans *transform.NamespaceTransform, tlsConfig utils.MongoTLSConfig) error {
	if conf.Options.FullSyncExecutorDebug {
		l.Logger.Infof("full_sync.executor.debug set, no need to create time-series or capped collections")
		return nil
	}
	if toConn == nil || len(nsSet) == 0 {
		return nil
	}

	// only ask the source about databases that hold a namespace we are syncing
	dbs := make(map[string]struct{})
	for ns := range nsSet {
		dbs[ns.Database] = struct{}{}
	}

	handled := make(map[string]struct{}, len(nsSet))
	for _, src := range sources {
		fromConn, err := utils.NewMongoCommunityConnWithTLS(src.URL, utils.VarMongoConnectModePrimary, true,
			utils.ReadWriteConcernLocal, utils.ReadWriteConcernDefault, tlsConfig)
		if err != nil {
			return fmt.Errorf("connect to source mongodb[%s] for time-series and capped collections failed: %v",
				utils.BlockMongoUrlPassword(src.URL, "***"), err)
		}

		for db := range dbs {
			specs, err := listSpecialCollectionSpecs(fromConn, db)
			if err != nil {
				fromConn.Close()
				return fmt.Errorf("list time-series and capped collections of source db[%v] failed: %v", db, err)
			}
			for _, spec := range specs {
				ns := utils.NS{Database: db, Collection: spec.name}
				if _, ok := nsSet[ns]; !ok {
					continue
				}
				toNS := utils.NewNS(nsTrans.Transform(ns.Str()))
				if _, done := handled[toNS.Str()]; done {
					continue
				}
				handled[toNS.Str()] = struct{}{}
				if err := createSpecialCollection(toConn, toNS, spec); err != nil {
					fromConn.Close()
					return err
				}
			}
		}
		fromConn.Close()
	}
	return nil
}

// TimeSeriesNamespacesInScope returns the synced source namespaces that are
// time-series collections. A full+incremental (sync_mode=all) run cannot safely
// replay them: full sync copies logical measurements (the target re-buckets
// them), while incremental replay writes physical bucket documents, so an
// insert whose source bucket overlaps the full-scan window can be counted twice
// and never hits an _id duplicate check.
func TimeSeriesNamespacesInScope(sources []*utils.MongoSource, nsSet map[utils.NS]struct{},
	tlsConfig utils.MongoTLSConfig) ([]utils.NS, error) {
	if len(nsSet) == 0 {
		return nil, nil
	}
	dbs := make(map[string]struct{})
	for ns := range nsSet {
		dbs[ns.Database] = struct{}{}
	}
	dbSpecs := make(map[string][]destCollectionSpec)
	for _, src := range sources {
		fromConn, err := utils.NewMongoCommunityConnWithTLS(src.URL, utils.VarMongoConnectModePrimary, true,
			utils.ReadWriteConcernLocal, utils.ReadWriteConcernDefault, tlsConfig)
		if err != nil {
			return nil, fmt.Errorf("connect to source mongodb[%s] for time-series scope check failed: %v",
				utils.SafeMongoTargetForURL(src.URL), err)
		}
		for db := range dbs {
			specs, listErr := listSpecialCollectionSpecs(fromConn, db)
			if listErr != nil {
				fromConn.Close()
				return nil, fmt.Errorf("list time-series collections of source db[%v] failed: %v", db, listErr)
			}
			dbSpecs[db] = append(dbSpecs[db], specs...)
		}
		fromConn.Close()
	}
	return collectTimeSeriesNamespaces(dbSpecs, nsSet), nil
}

func isDsCommandNotFound(err error) bool {
	if err == nil {
		return false
	}
	var se mongo.ServerError
	if errors.As(err, &se) && se.HasErrorCode(59) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no such command") || strings.Contains(msg, "unknown command")
}

// TargetUsesViewlessTimeSeries reports whether the target's effective FCV is
// >= 9.0 (viewless time-series mode). Targets without getParameter (old or
// DocumentDB-compatible endpoints) keep the legacy behavior.
func TargetUsesViewlessTimeSeries(conn *utils.MongoCommunityConn) (bool, error) {
	if conn == nil || conn.Client == nil {
		return false, nil
	}
	// Viewless time-series mode only exists on MongoDB 9.0+ (wire version 29).
	// Handshake first so legacy targets (notably 7.0 mongos, where getParameter
	// rejects featureCompatibilityVersion with InvalidOptions code 72) are
	// classified as known legacy without issuing the FCV probe.
	helloRes, err := conn.Client.Database("admin").RunCommand(nil, bson.D{{Key: "hello", Value: 1}}).Raw()
	if err != nil && isDsCommandNotFound(err) {
		helloRes, err = conn.Client.Database("admin").RunCommand(nil, bson.D{{Key: "isMaster", Value: 1}}).Raw()
	}
	if err != nil {
		return false, fmt.Errorf("target handshake failed: %w", err)
	}
	isMongos := false
	if v, err := helloRes.LookupErr("msg"); err == nil {
		if s, ok := v.StringValueOK(); ok && s == "isdbgrid" {
			isMongos = true
		}
	}
	maxWire := 0
	if v, err := helloRes.LookupErr("maxWireVersion"); err == nil {
		if iv, ok := v.Int32OK(); ok {
			maxWire = int(iv)
		}
	}
	if maxWire > 0 && maxWire < 29 {
		return false, nil
	}
	if isMongos {
		// mongos does not implement getParameter(featureCompatibilityVersion).
		// Wire version >=29 / unknown may be 9.0 viewless, so conservatively
		// treat it as possible viewless and let the caller reject unsafe combos.
		return true, nil
	}
	res, err := conn.Client.Database("admin").RunCommand(nil, bson.D{
		{Key: "getParameter", Value: 1},
		{Key: "featureCompatibilityVersion", Value: 1},
	}).Raw()
	if err != nil {
		msg := strings.ToLower(err.Error())
		if isDsCommandNotFound(err) || strings.Contains(msg, "no option found") {
			// Unknown wire version and FCV unavailable: cannot prove legacy.
			return false, fmt.Errorf("cannot determine target featureCompatibilityVersion: %w", err)
		}
		return false, fmt.Errorf("get target featureCompatibilityVersion failed: %w", err)
	}
	v, err := res.LookupErr("featureCompatibilityVersion")
	if err != nil {
		return false, fmt.Errorf("target featureCompatibilityVersion missing: %v", err)
	}
	var ver string
	if doc, ok := v.DocumentOK(); ok {
		verVal, err := doc.LookupErr("version")
		if err != nil {
			return false, fmt.Errorf("target featureCompatibilityVersion.version missing: %v", err)
		}
		s, ok := verVal.StringValueOK()
		if !ok {
			return false, fmt.Errorf("target featureCompatibilityVersion.version is not a string")
		}
		ver = s
	} else if s, ok := v.StringValueOK(); ok {
		ver = s
	} else {
		return false, fmt.Errorf("target featureCompatibilityVersion is neither document nor string")
	}
	parts := strings.Split(strings.TrimSpace(ver), ".")
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return false, fmt.Errorf("invalid target featureCompatibilityVersion %q: %v", ver, err)
	}
	return major >= 9, nil
}

func collectTimeSeriesNamespaces(dbSpecs map[string][]destCollectionSpec,
	nsSet map[utils.NS]struct{}) []utils.NS {
	seen := make(map[utils.NS]struct{})
	var found []utils.NS
	for db, specs := range dbSpecs {
		for _, spec := range specs {
			if spec.kind != kindTimeSeries {
				continue
			}
			ns := utils.NS{Database: db, Collection: spec.name}
			if _, ok := nsSet[ns]; !ok {
				continue
			}
			if _, done := seen[ns]; done {
				continue
			}
			seen[ns] = struct{}{}
			found = append(found, ns)
		}
	}
	sort.Slice(found, func(i, j int) bool { return found[i].Str() < found[j].Str() })
	return found
}

func listSpecialCollectionSpecs(conn *utils.MongoCommunityConn, db string) ([]destCollectionSpec, error) {
	// one pass covers both kinds, which are disjoint: a time-series collection
	// reports type "timeseries", a capped one is an ordinary "collection" carrying
	// options.capped
	cur, err := conn.Client.Database(db).ListCollections(nil, bson.M{
		"$or": bson.A{
			bson.M{"type": "timeseries"},
			bson.M{"options.capped": true},
		},
	})
	if err != nil {
		return nil, err
	}
	defer cur.Close(nil)

	var specs []destCollectionSpec
	for cur.Next(nil) {
		var doc struct {
			Name    string `bson:"name"`
			Type    string `bson:"type"`
			Options bson.M `bson:"options"`
		}
		if err := utils.UnmarshalBSON(cur.Current, &doc); err != nil {
			return nil, err
		}
		kind := kindCapped
		if doc.Type == "timeseries" {
			kind = kindTimeSeries
		}
		specs = append(specs, destCollectionSpec{name: doc.Name, kind: kind, options: doc.Options})
	}
	return specs, cur.Err()
}

func createSpecialCollection(toConn *utils.MongoCommunityConn, toNS utils.NS, spec destCollectionSpec) error {
	cur, err := toConn.Client.Database(toNS.Database).ListCollections(nil, bson.M{"name": toNS.Collection})
	if err != nil {
		return fmt.Errorf("list collection %v of dest mongodb failed: %v", toNS, err)
	}
	defer cur.Close(nil)
	for cur.Next(nil) {
		var doc struct {
			Type    string `bson:"type"`
			Options bson.M `bson:"options"`
		}
		if err := utils.UnmarshalBSON(cur.Current, &doc); err != nil {
			return fmt.Errorf("parse collection info of %v on the target failed: %v", toNS, err)
		}
		if spec.matchesTarget(doc.Type, doc.Options) {
			l.Logger.Infof("%v collection %v already exists in dest mongodb, keep it", spec.kind, toNS)
			return nil
		}
		l.Logger.Errorf("%v", spec.mismatchMessage(toNS, doc.Type))
		return nil
	}
	if err := cur.Err(); err != nil {
		return fmt.Errorf("list collection %v of dest mongodb failed: %v", toNS, err)
	}

	// pass the source's options through verbatim. For a capped collection they are
	// {capped, size, max} — listCollections reports uuid under info, not options,
	// so nothing unsettable leaks in. For a time-series collection they carry
	// timeField, metaField, granularity, the derived bucket span and
	// expireAfterSeconds. A target older than the source may reject a field it does
	// not know, which is a real incompatibility worth failing on rather than
	// papering over.
	cmd := bson.D{{"create", toNS.Collection}}
	for k, v := range spec.options {
		cmd = append(cmd, bson.E{Key: k, Value: v})
	}
	if err := toConn.Client.Database(toNS.Database).RunCommand(nil, cmd).Err(); err != nil {
		return fmt.Errorf("create %v collection %v of dest mongodb with options %v failed: %v",
			spec.kind, toNS, spec.options, err)
	}
	l.Logger.Infof("create %v collection %v of dest mongodb with options %v succeed",
		spec.kind, toNS, spec.options)
	return nil
}

func StartNamespaceSpecSyncForSharding(csUrl string, toConn *utils.MongoCommunityConn,
	nsTrans *transform.NamespaceTransform) error {
	l.Logger.Infof("document syncer namespace spec for sharding begin")

	var fromConn *utils.MongoCommunityConn
	var err error
	if fromConn, err = utils.NewMongoCommunityConnWithTLS(csUrl, utils.VarMongoConnectModePrimary, true,
		utils.ReadWriteConcernMajority, utils.ReadWriteConcernDefault,
		conf.Options.SourceTLSConfig()); err != nil {
		l.Logger.Infof("connect to [%s] failed. err[%v]", utils.SafeMongoTargetForURL(csUrl), err)
		return err
	}
	defer fromConn.Close()

	filterList := filter.NewDocFilterList()
	dbTrans := transform.NewDBTransform(conf.Options.TransformNamespace)

	type dbSpec struct {
		Db          string `bson:"_id"`
		Partitioned bool   `bson:"partitioned"`
	}
	var dbSpecDoc dbSpec
	var docCursor *mongo.Cursor
	// enable sharding for db
	docCursor, err = fromConn.Client.Database("config").Collection("databases").Find(nil, bson.M{})
	if err != nil {
		return err
	}
	for docCursor.Next(nil) {
		err = utils.UnmarshalBSON(docCursor.Current, &dbSpecDoc)
		if err != nil {
			l.Logger.Errorf("parse docCursor.Current[%v] failed", docCursor.Current)
			continue
		}
		if dbSpecDoc.Partitioned {
			if filterList.IterateFilter(dbSpecDoc.Db + ".$cmd") {
				l.Logger.Debugf("db:%v is filtered", dbSpecDoc.Db)
				continue
			}
			var toDbSpecDoc dbSpec
			toDbList := dbTrans.Transform(dbSpecDoc.Db)
			for _, toDb := range toDbList {

				err = toConn.Client.Database("config").Collection("databases").FindOne(nil,
					bson.D{{"_id", toDb}}).Decode(&toDbSpecDoc)
				if err == nil && toDbSpecDoc.Partitioned {
					continue
				}
				err = toConn.Client.Database("admin").RunCommand(nil,
					bson.D{{"enablesharding", toDb}}).Err()
				if err != nil {
					l.Logger.Criticalf("enable sharding for db %v of dest mongodb failed. %v", toDb, err)
					return errors.New(fmt.Sprintf("enable sharding for db %v of dest mongodb failed. %v",
						toDb, err))
				}
				l.Logger.Infof("enable sharding for db %v of dest mongodb successful", toDb)
			}
		}
	}
	if err := docCursor.Close(nil); err != nil {
		l.Logger.Criticalf("close iterator of config.database failed. %v", err)
	}

	type colSpec struct {
		Ns      string    `bson:"_id"`
		Key     *bson.Raw `bson:"key"`
		Unique  bool      `bson:"unique"`
		Dropped bool      `bson:"dropped"`
	}
	var colSpecDoc colSpec
	var collDocCursor *mongo.Cursor
	// enable sharding for db(shardCollection)
	collDocCursor, err = fromConn.Client.Database("config").Collection(
		"collections").Find(nil, bson.D{})
	if err != nil {
		return fmt.Errorf("find config.collections failed:%v", err)
	}
	for collDocCursor.Next(nil) {
		err = utils.UnmarshalBSON(collDocCursor.Current, &colSpecDoc)
		if err != nil {
			l.Logger.Errorf("parse colDocCursor.Current[%v] failed", collDocCursor.Current)
			continue
		}

		if !colSpecDoc.Dropped {
			if filterList.IterateFilter(colSpecDoc.Ns) {
				l.Logger.Debugf("Namespace is filtered. %v", colSpecDoc.Ns)
				continue
			}
			toNs := nsTrans.Transform(colSpecDoc.Ns)
			err = toConn.Client.Database("admin").RunCommand(nil,
				bson.D{
					{"shardCollection", toNs},
					{"key", colSpecDoc.Key},
					{"unique", colSpecDoc.Unique},
				}).Err()
			if err != nil && !in(toNs, conf.Options.SkipNSShareKeyVerify) {
				l.Logger.Criticalf("shardCollection for ns %v of dest mongodb failed. %v", toNs, err)
				return fmt.Errorf("shardCollection for ns %v of dest mongodb failed. %v", toNs, err)
			}
			l.Logger.Infof("shardCollection for ns %v of dest mongodb succeed", toNs)
		}
	}
	if err = docCursor.Close(nil); err != nil {
		l.Logger.Criticalf("close iterator of config.collections failed. %v", err)
	}

	l.Logger.Infof("document syncer namespace spec for sharding succeed")
	return nil
}

func StartIndexSync(indexMap map[utils.NS][]bson.D, toUrl string,
	nsTrans *transform.NamespaceTransform, background bool) (syncError error) {
	if conf.Options.FullSyncExecutorDebug {
		l.Logger.Infof("full_sync.executor.debug set, no need to sync index")
		return nil
	}

	type IndexNS struct {
		ns        utils.NS
		indexList []bson.D
	}

	l.Logger.Infof("start writing index with background[%v], indexMap length[%v]", background, len(indexMap))
	if len(indexMap) == 0 {
		l.Logger.Infof("finish writing index, but no data")
		return nil
	}

	collExecutorParallel := conf.Options.FullSyncReaderCollectionParallel
	namespaces := make(chan *IndexNS, collExecutorParallel)
	nimo.GoRoutine(func() {
		for ns, indexList := range indexMap {
			namespaces <- &IndexNS{ns: ns, indexList: indexList}
		}
		close(namespaces)
	})

	var wg sync.WaitGroup
	wg.Add(collExecutorParallel)
	for i := 0; i < collExecutorParallel; i++ {
		nimo.GoRoutine(func() {
			defer wg.Done()
			var conn *utils.MongoCommunityConn
			var err error
			conn, err = utils.NewMongoCommunityConnWithTLS(toUrl, utils.VarMongoConnectModePrimary, true,
				utils.ReadWriteConcernLocal, utils.ReadWriteConcernMajority, conf.Options.TunnelTLSConfig())
			if err != nil {
				l.Logger.Errorf("write index but create client fail: %v", err)
				return
			}
			defer conn.Close()

			for {
				indexNs, ok := <-namespaces
				if !ok {
					break
				}
				ns := indexNs.ns
				toNS := ns
				if nsTrans != nil {
					toNS = utils.NewNS(nsTrans.Transform(ns.Str()))
				}

				for _, index := range indexNs.indexList {
					// ignore _id
					if utils.HaveIdIndexKey(index) {
						continue
					}

					// field whitelist: skip indexes referencing non-whitelisted fields
					if fields := conf.Options.FullSyncFieldWhitelistMap[ns.Str()]; len(fields) > 0 {
						if !filter.IndexSpecCovered(index, fields) {
							l.Logger.Infof("skip index for ns[%v] not covered by field whitelist: %v", ns, index)
							continue
						}
					} else if fields := conf.Options.FullSyncFieldBlacklistMap[ns.Str()]; len(fields) > 0 {
						// field blacklist: skip indexes referencing any blacklisted field
						if !filter.IndexSpecAllowed(index, fields) {
							l.Logger.Infof("skip index for ns[%v] references blacklisted field: %v", ns, index)
							continue
						}
					}

					newIndex := bson.D{}
					for _, v := range index {
						if v.Key == "ns" || v.Key == "v" || v.Key == "background" {
							continue
						}
						newIndex = append(newIndex, v)
					}
					newIndex = append(newIndex, bson.E{Key: "background", Value: background})
					if out := conn.Client.Database(toNS.Database).RunCommand(nil, bson.D{
						{"createIndexes", toNS.Collection},
						{"indexes", []bson.D{newIndex}},
					}); out.Err() != nil {
						l.Logger.Warnf("Create index %v for ns %v of dest mongodb failed, this index is skipped. %v",
							oplog.GetKey(newIndex, "name"), ns, out.Err())
					}
				}
				l.Logger.Infof("Create indexes for ns %v of dest mongodb finish", toNS)
			}
		})
	}

	wg.Wait()
	l.Logger.Infof("finish writing index")
	return syncError
}

func Checkpoint(ckptMap map[string]utils.TimestampNode) error {
	for name, ts := range ckptMap {
		ckptManager := ckpt.NewCheckpointManager(name, 0)
		ckptManager.Get() // load checkpoint in ckptManager
		if err := ckptManager.Update(ts.Newest); err != nil {
			return err
		}
	}
	return nil
}

// DBSyncer (1 shard -> 1 DBSyncer)
type DBSyncer struct {
	// syncer id
	id int
	// source mongodb url
	FromMongoUrl string
	fromReplset  string
	// destination mongodb url
	ToMongoUrl string
	// start time of sync
	startTime time.Time
	// source is sharding?
	FromIsSharding bool

	nsTrans *transform.NamespaceTransform
	// filter orphan duplicate record
	orphanFilter *filter.OrphanFilter

	mutex sync.Mutex

	qos *utils.Qos // not owned

	replMetric *utils.ReplicationMetric

	// below are metric info
	metricNsMapLock sync.Mutex
	metricNsMap     map[utils.NS]*CollectionMetric // namespace map: db.collection -> collection metric

	totalCollections      int64
	finishedCollections   int64
	processingCollections int64
	waitingCollections    int64
}

func NewDBSyncer(
	id int,
	fromMongoUrl string,
	fromReplset string,
	toMongoUrl string,
	nsTrans *transform.NamespaceTransform,
	orphanFilter *filter.OrphanFilter,
	qos *utils.Qos,
	fromIsSharding bool) *DBSyncer {

	syncer := &DBSyncer{
		id:             id,
		FromMongoUrl:   fromMongoUrl,
		fromReplset:    fromReplset,
		ToMongoUrl:     toMongoUrl,
		nsTrans:        nsTrans,
		orphanFilter:   orphanFilter,
		qos:            qos,
		metricNsMap:    make(map[utils.NS]*CollectionMetric),
		replMetric:     utils.NewMetric(fromReplset, utils.TypeFull, utils.METRIC_TPS|utils.METRIC_SUCCESS),
		FromIsSharding: fromIsSharding,
	}
	syncer.updateCollectionProgressMetrics()

	return syncer
}

func (syncer *DBSyncer) String() string {
	return fmt.Sprintf("DBSyncer id[%v] source[%v] target[%v] startTime[%v]",
		syncer.id, utils.BlockMongoUrlPassword(syncer.FromMongoUrl, "***"),
		utils.BlockMongoUrlPassword(syncer.ToMongoUrl, "***"), syncer.startTime)
}

func (syncer *DBSyncer) Init() {
	syncer.RestAPI()
}

func (syncer *DBSyncer) Close() {
	l.Logger.Infof("syncer[%v] closed", syncer)
	syncer.replMetric.Close()
	//sleep 1 second for metric routine exit gracefully
	time.Sleep(1 * time.Second)
}

func (syncer *DBSyncer) Start() (syncError error) {
	syncer.startTime = time.Now()
	var wg sync.WaitGroup

	filterList := filter.NewDocFilterList()

	// get all namespace
	nsList, _, err := utils.GetDbNamespaceWithTLS(syncer.FromMongoUrl, filterList.IterateFilter,
		conf.Options.SourceTLSConfig())
	if err != nil {
		return err
	}

	if len(nsList) == 0 {
		l.Logger.Infof("%s finish, but no data", syncer)
		return
	}

	// create metric for each collection
	for _, ns := range nsList {
		metric := NewCollectionMetric()
		syncer.metricNsMap[ns] = metric
		syncer.updateSingleCollectionProgressMetric(ns, metric)
	}
	atomic.StoreInt64(&syncer.totalCollections, int64(len(nsList)))
	atomic.StoreInt64(&syncer.waitingCollections, int64(len(nsList)))
	syncer.updateCollectionProgressMetrics()

	collExecutorParallel := conf.Options.FullSyncReaderCollectionParallel
	namespaces := make(chan utils.NS, collExecutorParallel)

	wg.Add(len(nsList))

	nimo.GoRoutine(func() {
		for _, ns := range nsList {
			namespaces <- ns
		}
	})

	// run collection sync in parallel
	var nsDoneCount int32 = 0
	for i := 0; i < collExecutorParallel; i++ {
		collExecutorId := GenerateCollExecutorId()
		nimo.GoRoutine(func() {
			for {
				ns, ok := <-namespaces
				if !ok {
					break
				}

				toNS := utils.NewNS(syncer.nsTrans.Transform(ns.Str()))

				l.Logger.Infof("%s collExecutor-%d sync ns %v to %v begin", syncer, collExecutorId, ns, toNS)
				err := syncer.collectionSync(collExecutorId, ns, toNS)
				atomic.AddInt32(&nsDoneCount, 1)

				if err != nil {
					l.Logger.Criticalf("%s collExecutor-%d sync ns %v to %v failed. %v",
						syncer, collExecutorId, ns, toNS, err)
					syncError = fmt.Errorf("document syncer sync ns %v to %v failed. %v", ns, toNS, err)
				} else {
					process := int(atomic.LoadInt32(&nsDoneCount)) * 100 / len(nsList)
					l.Logger.Infof("%s collExecutor-%d sync ns %v to %v successful. db syncer-%d progress %v%%",
						syncer, collExecutorId, ns, toNS, syncer.id, process)
				}
				wg.Done()
			}
			l.Logger.Infof("%s collExecutor-%d finish", syncer, collExecutorId)
		})
	}

	wg.Wait()
	close(namespaces)

	return syncError
}

// start sync single collection
func (syncer *DBSyncer) collectionSync(collExecutorId int, ns utils.NS, toNS utils.NS) error {
	// writer
	colExecutor := NewCollectionExecutor(collExecutorId, syncer.ToMongoUrl, toNS, syncer, conf.Options.TunnelTLSConfig())
	if err := colExecutor.Start(); err != nil {
		return fmt.Errorf("start collectionSync failed: %v", err)
	}

	// splitter reader
	splitter := NewDocumentSplitter(syncer.FromMongoUrl, conf.Options.SourceTLSConfig(), ns)
	if splitter == nil {
		return fmt.Errorf("create splitter failed")
	}
	defer splitter.Close()

	// metric
	collectionMetric := syncer.metricNsMap[ns]
	atomic.StoreUint64(&collectionMetric.TotalCount, splitter.count)
	syncer.markCollectionProcessing(ns, collectionMetric)

	// run in several pieces
	var wg sync.WaitGroup
	wg.Add(conf.Options.FullSyncReaderParallelThread)
	for i := 0; i < conf.Options.FullSyncReaderParallelThread; i++ {
		go func() {
			defer wg.Done()
			for {
				reader, ok := <-splitter.readerChan
				if !ok || reader == nil {
					break
				}

				if err := syncer.splitSync(reader, colExecutor, collectionMetric); err != nil {
					l.Logger.Panicf("%v", err)
				}
			}
		}()
	}
	wg.Wait()
	l.Logger.Infof("%s all readers finish, wait all writers finish", syncer)

	// close writer
	if err := colExecutor.Wait(); err != nil {
		return fmt.Errorf("close writer failed: %v", err)
	}

	/*
	 * in the former version, we fetch indexes after all data finished. However, it'll
	 * have problem if the index is build/delete/update in the full-sync stage, the oplog
	 * will be replayed again, e.g., build index, which must be wrong.
	 */
	// fetch index

	// Verify that the number of documents actually read roughly matches
	// the expected total from collStats. A large discrepancy can expose a
	// failed cursor resume, although collStats can also include orphaned
	// documents or documents deleted while the sync is running.
	totalCount := atomic.LoadUint64(&collectionMetric.TotalCount)
	finishCount := atomic.LoadUint64(&collectionMetric.FinishCount)
	if totalCount > 0 {
		ratio := collectionMetric.ProgressRatio()
		if ratio < 0.9 {
			l.Logger.Warnf("collection[%v] sync completed with finishCount[%v] below totalCount[%v] (%.1f%%). "+
				"Investigate if unexpected: source collStats may include orphaned documents or concurrent deletes.",
				ns, finishCount, totalCount, ratio*100)
		} else {
			l.Logger.Infof("collection[%v] sync verification: finishCount[%v]/totalCount[%v] = %.1f%%",
				ns, finishCount, totalCount, ratio*100)
		}
	}

	// set collection finish
	syncer.markCollectionFinished(ns, collectionMetric)

	return nil
}

func (syncer *DBSyncer) splitSync(reader *DocumentReader, colExecutor *CollectionExecutor,
	collectionMetric *CollectionMetric) error {
	bufferSize := conf.Options.FullSyncReaderDocumentBatchSize
	buffer := make([]*bson.Raw, 0, bufferSize)
	bufferByteSize := 0

	const maxConsecutiveRetries = 10
	const initialRetryDelay = 5 * time.Second
	const maxRetryDelay = 20 * time.Second
	consecutiveRetries := 0
	retryDelay := initialRetryDelay

	for {
		doc, err := reader.NextDoc()
		if err != nil {
			// Retry transient source-side errors that are safe to continue
			// after cursor rebuild (e.g. QueryPlanKilled from orphan cleanup,
			// cursor timeouts, network resets). The cursor will be rebuilt
			// from lastReadID via ensureNetwork() so no data is lost.
			if isTransientReadError(err) && consecutiveRetries < maxConsecutiveRetries {
				consecutiveRetries++
				l.Logger.Warnf("splitter reader[%v] hit transient error, retrying (%d left) from lastReadID[%v]: %v",
					reader, maxConsecutiveRetries-consecutiveRetries, reader.lastReadID, err)
				reader.releaseCursor()
				time.Sleep(retryDelay)
				retryDelay *= 2
				if retryDelay > maxRetryDelay {
					retryDelay = maxRetryDelay
				}
				continue
			}
			return fmt.Errorf("splitter reader[%v] get next document failed: %v", reader, err)
		}

		// Retry limits apply only to consecutive failures. A reader can run for
		// hours and survive isolated cursor kills without exhausting its budget.
		consecutiveRetries = 0
		retryDelay = initialRetryDelay
		if doc == nil {
			syncer.addCollectionFinishedDocs(reader.ns, collectionMetric, uint64(len(buffer)))
			colExecutor.Sync(buffer)
			syncer.replMetric.AddSuccess(uint64(len(buffer))) // only used to calculate the tps which is extract from "success"
			break
		}

		syncer.replMetric.AddGet(1)

		if bufferByteSize+len(doc) > MaxBufferByteSize || len(buffer) >= bufferSize {
			syncer.addCollectionFinishedDocs(reader.ns, collectionMetric, uint64(len(buffer)))
			colExecutor.Sync(buffer)
			syncer.replMetric.AddSuccess(uint64(len(buffer))) // only used to calculate the tps which is extract from "success"
			buffer = make([]*bson.Raw, 0, bufferSize)
			bufferByteSize = 0
		}

		// transform dbRef for document
		if len(conf.Options.TransformNamespace) > 0 && conf.Options.IncrSyncDBRef {
			var docData bson.D
			if err := utils.UnmarshalBSON(doc, &docData); err != nil {
				l.Logger.Errorf("splitter reader[%v] do bson unmarshal %v failed. %v", reader, doc, err)
			} else {
				docData = transform.TransformDBRef(docData, reader.ns.Database, syncer.nsTrans)
				if v, err := bson.Marshal(docData); err != nil {
					l.Logger.Warnf("splitter reader[%v] do bson marshal %v failed. %v", reader, docData, err)
				} else {
					doc = v
				}
			}
		}

		buffer = append(buffer, &doc)
		bufferByteSize += len(doc)
	}

	l.Logger.Infof("splitter reader finishes: %v", reader)
	reader.Close()
	// reader.CloseMgo()
	return nil
}

// isTransientReadError checks whether a cursor read error is transient and safe
// to retry by rebuilding the cursor from lastReadID. These errors are caused by
// ephemeral server-side events (orphan range cleanup killing cursors, cursor
// timeouts on idle shards, network resets) and typically resolve on their own.
func isTransientReadError(err error) bool {
	if err == nil {
		return false
	}
	var commandError mongo.CommandError
	if errors.As(err, &commandError) {
		switch commandError.Code {
		case 43, 175, 237: // CursorNotFound, QueryPlanKilled, CursorKilled
			return true
		}
		switch commandError.Name {
		case "CursorNotFound", "QueryPlanKilled", "CursorKilled":
			return true
		}
	}

	// Also match by message substring for cases where the driver doesn't
	// expose the code properly (nested "caused by" chains from mongos)
	msg := strings.ToLower(err.Error())
	transientPatterns := []string{
		"queryplankilled",
		"cursornotfound",
		"cursorkilled",
		"orphan range cleanup",
		"read has been terminated",
		"cursor not found",
		"cursor id invalid",
	}
	for _, p := range transientPatterns {
		if strings.Contains(msg, p) {
			return true
		}
	}
	if strings.Contains(msg, "cursor id ") && strings.Contains(msg, " not found") {
		return true
	}
	return false
}

// RestAPI restful api
func (syncer *DBSyncer) RestAPI() {
	// progress api
	type OverviewInfo struct {
		Progress             string            `json:"progress"`                     // synced_collection_number / total_collection_number
		TotalCollection      int               `json:"total_collection_number"`      // total collection
		FinishedCollection   int               `json:"finished_collection_number"`   // finished
		ProcessingCollection int               `json:"processing_collection_number"` // in processing
		WaitCollection       int               `json:"wait_collection_number"`       // wait start
		CollectionMetric     map[string]string `json:"collection_metric"`            // collection_name -> process
	}

	utils.FullSyncHttpApi.RegisterAPI("/progress", nimo.HttpGet, func([]byte) interface{} {
		ret := OverviewInfo{
			CollectionMetric: make(map[string]string),
		}

		syncer.metricNsMapLock.Lock()
		defer syncer.metricNsMapLock.Unlock()

		ret.TotalCollection = len(syncer.metricNsMap)
		for ns, collectionMetric := range syncer.metricNsMap {
			ret.CollectionMetric[ns.Str()] = collectionMetric.String()
			switch collectionMetric.Status() {
			case StatusWaitStart:
				ret.WaitCollection += 1
			case StatusProcessing:
				ret.ProcessingCollection += 1
			case StatusFinish:
				ret.FinishedCollection += 1
			}
		}

		if ret.TotalCollection == 0 {
			ret.Progress = "100%"
		} else {
			ret.Progress = fmt.Sprintf("%.2f%%", float64(ret.FinishedCollection)/float64(ret.TotalCollection)*100)
		}

		return ret
	})
}

func (syncer *DBSyncer) markCollectionProcessing(ns utils.NS, collectionMetric *CollectionMetric) {
	if collectionMetric == nil {
		return
	}

	if collectionMetric.Status() == StatusWaitStart {
		atomic.AddInt64(&syncer.waitingCollections, -1)
		atomic.AddInt64(&syncer.processingCollections, 1)
	}
	collectionMetric.SetStatus(StatusProcessing)
	syncer.updateCollectionProgressMetrics()
	syncer.updateSingleCollectionProgressMetric(ns, collectionMetric)
}

func (syncer *DBSyncer) markCollectionFinished(ns utils.NS, collectionMetric *CollectionMetric) {
	if collectionMetric == nil {
		return
	}

	switch collectionMetric.Status() {
	case StatusWaitStart:
		atomic.AddInt64(&syncer.waitingCollections, -1)
	case StatusProcessing:
		atomic.AddInt64(&syncer.processingCollections, -1)
	}
	atomic.AddInt64(&syncer.finishedCollections, 1)
	collectionMetric.SetStatus(StatusFinish)
	syncer.updateCollectionProgressMetrics()
	syncer.updateSingleCollectionProgressMetric(ns, collectionMetric)
}

func (syncer *DBSyncer) updateCollectionProgressMetrics() {
	total := atomic.LoadInt64(&syncer.totalCollections)
	finished := atomic.LoadInt64(&syncer.finishedCollections)
	progressRatio := 1.0
	if total > 0 {
		progressRatio = float64(finished) / float64(total)
	}

	utils.FullSyncCollectionsTotalProm.WithLabelValues(syncer.fromReplset, utils.TypeFull).
		Set(float64(total))
	utils.FullSyncCollectionsFinishedProm.WithLabelValues(syncer.fromReplset, utils.TypeFull).
		Set(float64(finished))
	utils.FullSyncCollectionsProcessingProm.WithLabelValues(syncer.fromReplset, utils.TypeFull).
		Set(float64(atomic.LoadInt64(&syncer.processingCollections)))
	utils.FullSyncCollectionsWaitingProm.WithLabelValues(syncer.fromReplset, utils.TypeFull).
		Set(float64(atomic.LoadInt64(&syncer.waitingCollections)))
	utils.FullSyncCollectionsProgressRatioProm.WithLabelValues(syncer.fromReplset, utils.TypeFull).
		Set(progressRatio)
}

func (syncer *DBSyncer) addCollectionFinishedDocs(ns utils.NS, collectionMetric *CollectionMetric, n uint64) {
	if collectionMetric == nil {
		return
	}
	atomic.AddUint64(&collectionMetric.FinishCount, n)
	syncer.updateSingleCollectionProgressMetric(ns, collectionMetric)
}

func (syncer *DBSyncer) updateSingleCollectionProgressMetric(ns utils.NS, collectionMetric *CollectionMetric) {
	if collectionMetric == nil {
		return
	}
	utils.FullSyncCollectionStatusProm.WithLabelValues(syncer.fromReplset, utils.TypeFull, ns.Database, ns.Collection).
		Set(collectionMetric.StatusCode())
	utils.FullSyncCollectionDocsTotalProm.WithLabelValues(syncer.fromReplset, utils.TypeFull, ns.Database, ns.Collection).
		Set(float64(atomic.LoadUint64(&collectionMetric.TotalCount)))
	utils.FullSyncCollectionDocsFinishedProm.WithLabelValues(syncer.fromReplset, utils.TypeFull, ns.Database, ns.Collection).
		Set(float64(atomic.LoadUint64(&collectionMetric.FinishCount)))
	utils.FullSyncCollectionProgressRatioProm.WithLabelValues(syncer.fromReplset, utils.TypeFull, ns.Database, ns.Collection).
		Set(collectionMetric.ProgressRatio())
}
