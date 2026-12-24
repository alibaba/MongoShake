package executor

import (
	"strconv"
	"strings"

	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

type tsKind int

const (
	tsKindNormal tsKind = iota
	tsKindLegacy
	tsKindViewless
)

type metaLookupFunc func(db, coll string) (collMetaInfo, error)

type ddlTarget struct {
	DB           string
	Coll         string
	Cmd          string
	RenameToDB   string
	RenameToColl string
	HasRenameTo  bool
}

func splitNS(ns, defaultDB, defaultColl string) (string, string) {
	if ns == "" {
		return defaultDB, defaultColl
	}
	parts := strings.SplitN(ns, ".", 2)
	if len(parts) != 2 {
		return defaultDB, ns
	}
	return parts[0], parts[1]
}

// extractDDLTarget resolves the real collection targeted by an op:"c" oplog
// entry, without relying on the caller's collection arg (which is "$cmd" when
// namespace transform is disabled).
func extractDDLTarget(pLog *oplog.PartialLog, defaultDB, defaultColl string) ddlTarget {
	db, coll := defaultDB, defaultColl
	if pLog.Namespace != "" {
		db, _ = splitNS(pLog.Namespace, defaultDB, defaultColl)
	}
	t := ddlTarget{DB: db, Coll: coll}
	cmd, found := oplog.ExtraCommandName(pLog.Object)
	if !found {
		if len(pLog.Object) > 0 {
			t.Cmd = pLog.Object[0].Key
		}
		return t
	}
	t.Cmd = cmd
	switch cmd {
	case "create", "createIndexes", "collMod", "drop", "deleteIndex", "deleteIndexes",
		"dropIndex", "dropIndexes", "commitIndexBuild", "startIndexBuild", "abortIndexBuild":
		if s, ok := oplog.GetKey(pLog.Object, cmd).(string); ok {
			t.Coll = s
		}
	case "renameCollection":
		if from, ok := oplog.GetKey(pLog.Object, cmd).(string); ok {
			t.DB, t.Coll = splitNS(from, defaultDB, defaultColl)
		}
		if to, ok := oplog.GetKey(pLog.Object, "to").(string); ok {
			t.RenameToDB, t.RenameToColl = splitNS(to, defaultDB, defaultColl)
			t.HasRenameTo = true
		}
	}
	return t
}

func isLegacyBucketsColl(coll string) bool {
	return strings.HasPrefix(coll, utils.VarSystemBucketsPrefix)
}

// classifyTimeseriesOp decides whether an oplog entry should be replayed with
// legacy bucket logic, viewless timeseries logic, or ordinary collection logic.
// It returns a FatalReplayError for deterministic unsupported combinations.
func classifyTimeseriesOp(pLog *oplog.PartialLog, defaultDB, defaultColl string,
	topo targetTopoInfo, lookup metaLookupFunc) (tsKind, error) {

	if pLog == nil {
		return tsKindNormal, nil
	}
	// Unpacked inner ops may carry only the internal requirement flag when the
	// source applyOps marked isTimeseries only on the outer envelope. Enforce
	// target capability without treating mixed ordinary inner ops as timeseries.
	if pLog.RequiresViewlessTarget && (topo.IsMongos || !topo.ViewlessMode) {
		db, coll := splitNS(pLog.Namespace, defaultDB, defaultColl)
		if topo.IsMongos {
			return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
		}
		if !topo.FCVKnown && topo.FCVErr != "" {
			return tsKindNormal, fatalReplayf("cannot determine target FCV for viewless replay %s.%s: %s",
				db, coll, topo.FCVErr)
		}
		return tsKindNormal, fatalReplayf("viewless timeseries replay %s.%s requires a viewless target (FCV >= 9.0)",
			db, coll)
	}

	if pLog.Operation == "c" {
		t := extractDDLTarget(pLog, defaultDB, defaultColl)
		if t.Cmd == "upgradeDowngradeViewlessTimeseries" {
			return tsKindNormal, fatalReplayf("replay window crosses 9.0 FCV upgrade point " +
				"(upgradeDowngradeViewlessTimeseries is not supported)")
		}

		// An outer flagged applyOps still requires a viewless non-mongos target
		// even if its transaction-inner operations omit isTimeseries.
		if pLog.IsTimeseries && (topo.IsMongos || !topo.ViewlessMode) {
			if topo.IsMongos {
				return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
			}
			if !topo.FCVKnown && topo.FCVErr != "" {
				return tsKindNormal, fatalReplayf("cannot determine target FCV for viewless DDL %s.%s: %s",
					t.DB, t.Coll, topo.FCVErr)
			}
			return tsKindNormal, fatalReplayf("viewless timeseries DDL %s.%s requires a viewless target "+
				"(FCV >= 9.0)", t.DB, t.Coll)
		}

		// Outer applyOps reaching the writer must be classified by its inner ops.
		if t.Cmd == "applyOps" {
			innerOps, innerErr := oplog.ExtractInnerOps(&pLog.ParsedLog)
			if innerErr != nil {
				l.Logger.Warnf("classifyTimeseriesOp: failed to extract inner ops from applyOps ns[%s]: %v",
					pLog.Namespace, innerErr)
				return tsKindNormal, nil
			}
			for i := range innerOps {
				innerLog := &oplog.PartialLog{ParsedLog: innerOps[i]}
				innerDB, innerColl := splitNS(innerLog.Namespace, defaultDB, defaultColl)
				kind, kerr := classifyTimeseriesOp(innerLog, innerDB, innerColl, topo, lookup)
				if kerr != nil {
					return tsKindNormal, kerr
				}
				if kind == tsKindViewless {
					return tsKindViewless, nil
				}
			}
			return tsKindNormal, nil
		}

		// legacy buckets DDL (e.g. create system.buckets.xxx)
		if isLegacyBucketsColl(t.Coll) ||
			(t.HasRenameTo && isLegacyBucketsColl(t.RenameToColl)) {
			if topo.ViewlessMode {
				return tsKindNormal, fatalReplayf("legacy system.buckets DDL %s cannot be applied to viewless target "+
					"(cross-FCV-upgrade window is not supported)", t.Coll)
			}
			return tsKindLegacy, nil
		}

		if !topo.ViewlessMode {
			if pLog.IsTimeseries {
				if topo.IsMongos {
					return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
				}
				if !topo.FCVKnown && topo.FCVErr != "" {
					return tsKindNormal, fatalReplayf("cannot determine target FCV for viewless DDL %s.%s: %s",
						t.DB, t.Coll, topo.FCVErr)
				}
				return tsKindNormal, fatalReplayf("viewless timeseries DDL %s.%s requires a viewless target "+
					"(FCV >= 9.0)", t.DB, t.Coll)
			}
			return tsKindNormal, nil
		}

		switch t.Cmd {
		case "createIndexes", "commitIndexBuild":
			meta, err := lookup(t.DB, t.Coll)
			if err != nil {
				return tsKindNormal, err
			}
			if pLog.IsTimeseries {
				if topo.IsMongos {
					return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
				}
				if !meta.Exists || meta.Type != "timeseries" {
					return tsKindNormal, fatalReplayf("viewless %s on %s.%s requires existing timeseries target "+
						"(exists=%v type=%q)", t.Cmd, t.DB, t.Coll, meta.Exists, meta.Type)
				}
				return tsKindViewless, nil
			}
			if !meta.Exists {
				return tsKindNormal, fatalReplayf("%s on missing target collection %s.%s is refused",
					t.Cmd, t.DB, t.Coll)
			}
			if meta.Type == "timeseries" {
				if topo.IsMongos {
					return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
				}
				return tsKindViewless, nil
			}
			if meta.Type != "collection" {
				return tsKindNormal, fatalReplayf("%s on target %s.%s with type %q is refused",
					t.Cmd, t.DB, t.Coll, meta.Type)
			}
			return tsKindNormal, nil

		case "create":
			// Ordinary view creation must keep NamespaceExists idempotency; only
			// viewless timeseries creates (flagged) or timeseries-target creates
			// participate in viewless classification.
			if !pLog.IsTimeseries && oplog.GetKey(pLog.Object, "viewOn") != nil {
				return tsKindNormal, nil
			}
			meta, err := lookup(t.DB, t.Coll)
			if err != nil {
				return tsKindNormal, err
			}
			if pLog.IsTimeseries {
				if topo.IsMongos {
					return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
				}
				if meta.Exists && meta.Type != "timeseries" {
					return tsKindNormal, fatalReplayf("viewless create on %s.%s targets existing type %q",
						t.DB, t.Coll, meta.Type)
				}
				return tsKindViewless, nil
			}
			if meta.Exists && meta.Type == "timeseries" {
				if topo.IsMongos {
					return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
				}
				return tsKindViewless, nil
			}
			if meta.Exists && meta.Type == "view" {
				return tsKindNormal, fatalReplayf("create on %s.%s targets a view", t.DB, t.Coll)
			}
			return tsKindNormal, nil

		case "drop", "dropIndexes", "deleteIndexes", "dropIndex", "deleteIndex", "collMod":
			meta, err := lookup(t.DB, t.Coll)
			if err != nil {
				return tsKindNormal, err
			}
			if pLog.IsTimeseries {
				if topo.IsMongos {
					return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
				}
				if meta.Exists && meta.Type != "timeseries" {
					return tsKindNormal, fatalReplayf("viewless %s on %s.%s targets existing type %q",
						t.Cmd, t.DB, t.Coll, meta.Type)
				}
				return tsKindViewless, nil
			}
			if meta.Exists && meta.Type == "timeseries" {
				if topo.IsMongos {
					return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
				}
				return tsKindViewless, nil
			}
			return tsKindNormal, nil

		case "renameCollection":
			fromMeta, err := lookup(t.DB, t.Coll)
			if err != nil {
				return tsKindNormal, err
			}
			toMeta := collMetaInfo{}
			if t.HasRenameTo {
				toMeta, err = lookup(t.RenameToDB, t.RenameToColl)
				if err != nil {
					return tsKindNormal, err
				}
			}
			viewlessRename := pLog.IsTimeseries || fromMeta.Type == "timeseries" || toMeta.Type == "timeseries"
			if viewlessRename {
				if topo.IsMongos {
					return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
				}
				// Source missing while destination is an existing timeseries is
				// ambiguous: it can mean a completed rename replay, or an unrelated
				// collection already occupying the destination name. Without a
				// trusted target collection identity / persisted DDL execution
				// record we must not silently let NamespaceNotFound advance the
				// checkpoint.
				if !fromMeta.Exists && t.HasRenameTo && toMeta.Exists && toMeta.Type == "timeseries" {
					return tsKindNormal, fatalReplayf("cannot confirm whether viewless renameCollection %s.%s -> %s.%s was already applied: "+
						"source is missing while destination is an existing timeseries collection",
						t.DB, t.Coll, t.RenameToDB, t.RenameToColl)
				}
				if !fromMeta.Exists || fromMeta.Type != "timeseries" {
					return tsKindNormal, fatalReplayf("viewless renameCollection source %s.%s missing or type %q",
						t.DB, t.Coll, fromMeta.Type)
				}
				if t.HasRenameTo && toMeta.Exists && toMeta.Type != "timeseries" {
					return tsKindNormal, fatalReplayf("viewless renameCollection dest %s.%s has type %q",
						t.RenameToDB, t.RenameToColl, toMeta.Type)
				}
				return tsKindViewless, nil
			}
			return tsKindNormal, nil

		default:
			if pLog.IsTimeseries && topo.IsMongos {
				return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
			}
			return tsKindNormal, nil
		}
	}

	// DML (i/u/d)
	if isLegacyBucketsColl(defaultColl) {
		if topo.ViewlessMode {
			return tsKindNormal, fatalReplayf("legacy system.buckets oplog %s.%s cannot be applied to viewless target "+
				"(cross-FCV-upgrade window is not supported)", defaultDB, defaultColl)
		}
		return tsKindLegacy, nil
	}

	if !topo.ViewlessMode {
		if pLog.IsTimeseries {
			if topo.IsMongos {
				return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
			}
			if !topo.FCVKnown && topo.FCVErr != "" {
				return tsKindNormal, fatalReplayf("cannot determine target FCV for viewless oplog %s.%s: %s",
					defaultDB, defaultColl, topo.FCVErr)
			}
			return tsKindNormal, fatalReplayf("viewless timeseries oplog %s.%s requires a viewless target (FCV >= 9.0)",
				defaultDB, defaultColl)
		}
		// FCV unavailable (e.g. getParameter denied or mongos target): ordinary
		// CRUD is allowed against old/ordinary targets, but a timeseries target
		// must fail loud because viewless-vs-legacy cannot be determined, and
		// unmarked transaction-inner ops on viewless targets would otherwise be
		// replayed as plain updates (e.g. unknown Key[b=...] swallowed by --skipFailure).
		if !topo.FCVKnown {
			meta, err := lookup(defaultDB, defaultColl)
			if err != nil {
				return tsKindNormal, err
			}
			if meta.Exists && meta.Type == "timeseries" {
				return tsKindNormal, fatalReplayf("cannot determine viewless/legacy mode for timeseries target %s.%s: "+
					"FCV unavailable (%s)", defaultDB, defaultColl, topo.FCVErr)
			}
		}
		return tsKindNormal, nil
	}

	meta, err := lookup(defaultDB, defaultColl)
	if err != nil {
		return tsKindNormal, err
	}
	if meta.Exists && meta.Type == "timeseries" {
		if topo.IsMongos {
			return tsKindNormal, fatalReplayf("viewless timeseries replay is not supported on mongos target")
		}
		return tsKindViewless, nil
	}
	if pLog.IsTimeseries {
		return tsKindNormal, fatalReplayf("viewless timeseries op %s on %s.%s requires existing timeseries target "+
			"(exists=%v type=%q)", pLog.Operation, defaultDB, defaultColl, meta.Exists, meta.Type)
	}
	if meta.Exists {
		if meta.Type != "collection" {
			return tsKindNormal, fatalReplayf("target %s.%s has type %q; refusing %s replay",
				defaultDB, defaultColl, meta.Type, pLog.Operation)
		}
		return tsKindNormal, nil
	}
	// A missing collection is not evidence of a viewless time-series event:
	// ordinary insert/update/delete replay must keep its previous behavior
	// (implicit create / no-op delete / configured upsert). Flagged viewless
	// events were already rejected above because the target must exist.
	return tsKindNormal, nil
}

func classifyWriterOp(conn *utils.MongoCommunityConn, pLog *oplog.PartialLog, db, coll string) (tsKind, error) {
	topo, err := fetchTargetTopo(conn)
	if err != nil {
		return tsKindNormal, err
	}
	return classifyTimeseriesOp(pLog, db, coll, topo, func(d, c string) (collMetaInfo, error) {
		return fetchCollectionMeta(conn, d, c)
	})
}

type writerClassResult struct {
	kind tsKind
	err  error
}

// classifyWriterOpMemo memoizes classification within one writer batch/call,
// avoiding a per-op listCollections RPC for every record of the same namespace
// while still re-checking target metadata on the next batch (missing targets are
// intentionally not cached globally).
func classifyWriterOpMemo(conn *utils.MongoCommunityConn, pLog *oplog.PartialLog,
	db, coll string, memo map[string]writerClassResult) (tsKind, error) {
	key := pLog.Operation + "|" + strconv.FormatBool(pLog.IsTimeseries) + "|" +
		strconv.FormatBool(pLog.RequiresViewlessTarget)
	if res, ok := memo[key]; ok {
		return res.kind, res.err
	}
	kind, err := classifyWriterOp(conn, pLog, db, coll)
	memo[key] = writerClassResult{kind: kind, err: err}
	return kind, err
}
