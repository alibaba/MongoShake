package executor

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"

	utils "github.com/alibaba/MongoShake/v2/common"
)

// MongoDB 5.0 introduced time-series collections and reports maxWireVersion 13
// (WIRE_VERSION_50). Older mongos instances cannot host time-series collections
// at all, so they are treated as known legacy without listCollections
// (authorizedCollections only works from 4.0+). MongoDB 5.0+ mongos keeps
// metadata fallback so unmarked viewless bucket ops targeting a legacy
// time-series collection fail loud instead of being replayed as plain updates.
const minTimeseriesWireVersion = 13

func applyMongosWireVersion(info *targetTopoInfo, maxWireVersion int) {
	info.IsMongos = true
	info.FCVKnown = maxWireVersion > 0 && maxWireVersion < minTimeseriesWireVersion
	info.ViewlessMode = false
}

type targetTopoInfo struct {
	IsMongos     bool
	ViewlessMode bool // target FCV major >= 9.0 (only when FCVKnown)
	FCVKnown     bool
	FCVErr       string
}

type collMetaInfo struct {
	Exists bool
	Type   string
}

type collMetaEntry struct {
	gen  uint64
	info collMetaInfo
}

var tsMetaStore = struct {
	sync.RWMutex
	gen   uint64
	colls map[string]collMetaEntry
	topo  map[string]targetTopoInfo
}{
	colls: make(map[string]collMetaEntry),
	topo:  make(map[string]targetTopoInfo),
}

// ResetTimeseriesMetaCacheForTest clears the process-wide metadata/topology cache.
func ResetTimeseriesMetaCacheForTest() {
	tsMetaStore.Lock()
	defer tsMetaStore.Unlock()
	tsMetaStore.gen++
	tsMetaStore.colls = make(map[string]collMetaEntry)
	tsMetaStore.topo = make(map[string]targetTopoInfo)
}

func bumpTimeseriesMetaGeneration() {
	tsMetaStore.Lock()
	tsMetaStore.gen++
	tsMetaStore.colls = make(map[string]collMetaEntry)
	tsMetaStore.Unlock()
}

func tsCacheKey(db, coll string) string {
	return db + "." + coll
}

func targetCollKey(conn *utils.MongoCommunityConn, db, coll string) string {
	return targetTopoKey(conn) + "|" + tsCacheKey(db, coll)
}

func currentMetaGen() uint64 {
	tsMetaStore.RLock()
	defer tsMetaStore.RUnlock()
	return tsMetaStore.gen
}

func targetTopoKey(conn *utils.MongoCommunityConn) string {
	if conn == nil {
		return ""
	}
	if conn.URL != "" {
		return conn.URL
	}
	if conn.Client == nil {
		return ""
	}
	return fmt.Sprintf("%p", conn)
}

func isDeterministicMongoCode(code int) bool {
	// Unauthorized, AuthenticationFailed, BadValue, CommandNotFound,
	// InvalidOptions, InvalidNamespace
	switch code {
	case 13, 18, 2, 59, 72, 73:
		return true
	}
	return false
}

func isDeterministicCommandError(err error) bool {
	if err == nil {
		return false
	}
	// WriteException/BulkWriteException implement ServerError but represent
	// per-record write errors; classifying the whole batch as fatal would hide
	// structured mixed-error handling (dup + validation/permission).
	if _, _, ok := utils.InspectWriteError(err); ok {
		return false
	}
	var se mongo.ServerError
	if errors.As(err, &se) {
		for _, code := range []int{13, 18, 2, 59, 72, 73} {
			if se.HasErrorCode(code) {
				return true
			}
		}
	}
	return false
}

func isCommandNotFoundError(err error) bool {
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

func parseFCVMajor(version string) (int, error) {
	version = strings.TrimSpace(version)
	if version == "" {
		return 0, fmt.Errorf("empty featureCompatibilityVersion")
	}
	parts := strings.Split(version, ".")
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		return 0, fmt.Errorf("invalid featureCompatibilityVersion %q: %v", version, err)
	}
	return major, nil
}

func parseFCVMajorFromResponse(res bson.Raw) (int, error) {
	if len(res) == 0 {
		return 0, fmt.Errorf("empty getParameter response")
	}
	v, err := res.LookupErr("featureCompatibilityVersion")
	if err != nil {
		return 0, fmt.Errorf("featureCompatibilityVersion missing: %v", err)
	}
	if doc, ok := v.DocumentOK(); ok {
		verVal, err := doc.LookupErr("version")
		if err != nil {
			return 0, fmt.Errorf("featureCompatibilityVersion.version missing: %v", err)
		}
		ver, ok := verVal.StringValueOK()
		if !ok {
			return 0, fmt.Errorf("featureCompatibilityVersion.version is not a string")
		}
		return parseFCVMajor(ver)
	}
	// MongoDB 3.4 returns the FCV parameter as a bare string ("3.4").
	if ver, ok := v.StringValueOK(); ok {
		return parseFCVMajor(ver)
	}
	return 0, fmt.Errorf("featureCompatibilityVersion is neither document nor string")
}

func parseHelloMaxWireVersion(res bson.Raw) int {
	v, err := res.LookupErr("maxWireVersion")
	if err != nil {
		return 0
	}
	iv, ok := v.Int32OK()
	if !ok {
		return 0
	}
	return int(iv)
}

func fetchTargetTopo(conn *utils.MongoCommunityConn) (targetTopoInfo, error) {
	if conn == nil || conn.Client == nil {
		return targetTopoInfo{}, fmt.Errorf("target connection is not initialized")
	}
	if conn.URL == "" {
		// Directly constructed test clients (mtest mocks) have no configured
		// target URL; keep legacy behavior without sending extra handshake
		// commands that would consume their scripted mock responses.
		return targetTopoInfo{FCVKnown: true, ViewlessMode: false}, nil
	}
	key := targetTopoKey(conn)
	if key != "" {
		tsMetaStore.RLock()
		if info, ok := tsMetaStore.topo[key]; ok {
			tsMetaStore.RUnlock()
			return info, nil
		}
		tsMetaStore.RUnlock()
	}

	ctx := context.Background()
	var info targetTopoInfo

	// `hello` was introduced in MongoDB 5.0; fall back to legacy `isMaster`
	// so MongoDB 4.x targets keep working for ordinary CRUD replays.
	helloRes, err := conn.Client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).DecodeBytes()
	if err != nil && isCommandNotFoundError(err) {
		helloRes, err = conn.Client.Database("admin").RunCommand(ctx, bson.D{{Key: "isMaster", Value: 1}}).DecodeBytes()
	}
	if err != nil {
		if isDeterministicCommandError(err) {
			return info, fatalReplayf("target handshake failed with deterministic error: %v", err)
		}
		return info, fmt.Errorf("target handshake failed: %w", err)
	}
	if v, err := helloRes.LookupErr("msg"); err == nil {
		if s, ok := v.StringValueOK(); ok && s == "isdbgrid" {
			info.IsMongos = true
		}
	}

	maxWireVersion := parseHelloMaxWireVersion(helloRes)
	if info.IsMongos {
		// mongos does not implement getParameter(featureCompatibilityVersion).
		// Pre-viewless versions are known legacy; newer/unknown versions keep
		// metadata fallback for unmarked transaction-inner operations.
		applyMongosWireVersion(&info, maxWireVersion)
		if key != "" {
			tsMetaStore.Lock()
			tsMetaStore.topo[key] = info
			tsMetaStore.Unlock()
		}
		return info, nil
	}

	if maxWireVersion > 0 && maxWireVersion < minTimeseriesWireVersion {
		// Pre-5.0 targets cannot host time-series collections; skip both the
		// FCV probe and per-op listCollections so restricted accounts that can
		// only write keep working (e.g. MongoDB 3.6). Explicitly flagged
		// viewless events are still rejected by classification.
		info.FCVKnown = true
		info.ViewlessMode = false
	} else {
		fcvRes, err := conn.Client.Database("admin").RunCommand(ctx, bson.D{
			{Key: "getParameter", Value: 1},
			{Key: "featureCompatibilityVersion", Value: 1},
		}).DecodeBytes()
		if err != nil {
			if isDeterministicCommandError(err) {
				// Defer fail-loud until a path actually needs viewless determination;
				// ordinary CRUD on old or restricted targets must keep working.
				info.FCVKnown = false
				info.FCVErr = err.Error()
			} else {
				return info, fmt.Errorf("getParameter featureCompatibilityVersion failed: %w", err)
			}
		} else if major, perr := parseFCVMajorFromResponse(fcvRes); perr != nil {
			info.FCVKnown = false
			info.FCVErr = perr.Error()
		} else {
			info.FCVKnown = true
			info.ViewlessMode = major >= 9
		}
	}

	if key != "" {
		tsMetaStore.Lock()
		tsMetaStore.topo[key] = info
		tsMetaStore.Unlock()
	}
	return info, nil
}
func fetchCollectionMeta(conn *utils.MongoCommunityConn, db, coll string) (collMetaInfo, error) {
	key := targetCollKey(conn, db, coll)
	gen := currentMetaGen()
	tsMetaStore.RLock()
	if entry, ok := tsMetaStore.colls[key]; ok && entry.gen == gen {
		tsMetaStore.RUnlock()
		return entry.info, nil
	}
	tsMetaStore.RUnlock()

	ctx := context.Background()
	res, err := conn.Client.Database(db).RunCommand(ctx, bson.D{
		{Key: "listCollections", Value: 1},
		{Key: "filter", Value: bson.D{{Key: "name", Value: coll}}},
		// authorizedCollections lets minimal-privilege accounts (insert/update/
		// remove only) list the collections they can already write; nameOnly
		// keeps the response limited to name/type without full metadata.
		{Key: "authorizedCollections", Value: true},
		{Key: "nameOnly", Value: true},
	}).DecodeBytes()
	if err != nil {
		if isDeterministicCommandError(err) {
			return collMetaInfo{}, fatalReplayf("listCollections on %s.%s failed with deterministic error: %v",
				db, coll, err)
		}
		return collMetaInfo{}, fmt.Errorf("listCollections on %s.%s failed: %w", db, coll, err)
	}

	info := collMetaInfo{}
	if curVal, err := res.LookupErr("cursor"); err == nil {
		if cur, ok := curVal.DocumentOK(); ok {
			if batchVal, err := cur.LookupErr("firstBatch"); err == nil {
				if arr, ok := batchVal.ArrayOK(); ok {
					vals, err := arr.Values()
					if err == nil && len(vals) > 0 {
						info.Exists = true
						if doc, ok := vals[0].DocumentOK(); ok {
							if tv, err := doc.LookupErr("type"); err == nil {
								info.Type, _ = tv.StringValueOK()
							}
						}
					}
				}
			}
		}
	}

	// Never cache a missing collection: ordinary inserts may implicitly create
	// it without a DDL barrier, and the next update must re-check target metadata.
	if info.Exists && currentMetaGen() == gen {
		tsMetaStore.Lock()
		if tsMetaStore.gen == gen {
			tsMetaStore.colls[key] = collMetaEntry{gen: gen, info: info}
		}
		tsMetaStore.Unlock()
	}
	return info, nil
}
