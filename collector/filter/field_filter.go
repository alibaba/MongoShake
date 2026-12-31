package filter

import (
	"sort"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/alibaba/MongoShake/v2/oplog"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

// firstComponent returns the part of a field path before the first dot, so a
// whitelisted top-level field also matches its sub-path updates (e.g. selecting
// "profile" keeps "profile.city"). See SDD 2026-09-22 section 3.
func firstComponent(path string) string {
	if i := strings.IndexByte(path, '.'); i >= 0 {
		return path[:i]
	}
	return path
}

// BuildInclusionProjection builds {_id:1, f1:1, ...} for server-side projection.
// Keys are sorted for deterministic output.
func BuildInclusionProjection(fields map[string]struct{}) bson.D {
	names := make([]string, 0, len(fields))
	for f := range fields {
		names = append(names, f)
	}
	sort.Strings(names)

	proj := make(bson.D, 0, len(fields)+1)
	proj = append(proj, bson.E{Key: "_id", Value: 1})
	for _, f := range names {
		proj = append(proj, bson.E{Key: f, Value: 1})
	}
	return proj
}

// BuildExclusionProjection builds {big1:0, big2:0, ...} for server-side exclusion
// projection (blacklist). _id is intentionally omitted: exclusion projection keeps
// _id by default and cannot mix inclusion/exclusion values. Keys are sorted.
func BuildExclusionProjection(fields map[string]struct{}) bson.D {
	names := make([]string, 0, len(fields))
	for f := range fields {
		names = append(names, f)
	}
	sort.Strings(names)

	proj := make(bson.D, 0, len(fields))
	for _, f := range names {
		proj = append(proj, bson.E{Key: f, Value: 0})
	}
	return proj
}

// ProjectDocument keeps _id and top-level fields whose name is exactly whitelisted.
// Used for insert / replace / looked-up full documents.
func ProjectDocument(doc bson.D, fields map[string]struct{}) bson.D {
	out := make(bson.D, 0, len(fields)+1)
	for _, e := range doc {
		if e.Key == "_id" {
			out = append(out, e)
			continue
		}
		if _, ok := fields[e.Key]; ok {
			out = append(out, e)
		}
	}
	return out
}

// ExcludeDocument keeps _id and every top-level field NOT in the blacklist.
// Dual of ProjectDocument; used for insert / replace / looked-up full documents.
func ExcludeDocument(doc bson.D, fields map[string]struct{}) bson.D {
	out := make(bson.D, 0, len(doc))
	for _, e := range doc {
		if e.Key == "_id" {
			out = append(out, e)
			continue
		}
		if _, ok := fields[e.Key]; !ok {
			out = append(out, e)
		}
	}
	return out
}

// FilterModifiers keeps only $set/$unset/$push entries whose first path component is
// whitelisted. Returns the rebuilt modifier object and whether nothing remains
// (caller should drop the event in that case). $push carries change-stream array
// truncation (#986) and must be filtered too, else a pure truncation is dropped and
// a mixed event leaks non-whitelisted arrays.
func FilterModifiers(obj bson.D, fields map[string]struct{}) (bson.D, bool) {
	out := make(bson.D, 0, len(obj))
	for _, e := range obj {
		switch e.Key {
		case "$set", "$unset", "$push":
			kept := filterModifierValue(e.Value, fields)
			if len(kept) == 0 {
				continue
			}
			out = append(out, bson.E{Key: e.Key, Value: kept})
		default:
			out = append(out, e)
		}
	}
	return out, len(out) == 0
}

func filterModifierValue(val interface{}, fields map[string]struct{}) bson.M {
	kept := bson.M{}
	switch v := val.(type) {
	case bson.M:
		for k, mv := range v {
			if _, ok := fields[firstComponent(k)]; ok {
				kept[k] = mv
			}
		}
	case bson.D:
		for _, e := range v {
			if _, ok := fields[firstComponent(e.Key)]; ok {
				kept[e.Key] = e.Value
			}
		}
	}
	return kept
}

// FilterModifiersExclude keeps $set/$unset/$push entries whose first path component is
// NOT blacklisted. Dual of FilterModifiers; returns the rebuilt modifier and
// whether nothing remains (caller drops the event then). $push (change-stream array
// truncation, #986) must be filtered too: a pure non-blacklisted truncation must be
// kept, and a blacklisted array truncation must not leak into the target.
func FilterModifiersExclude(obj bson.D, fields map[string]struct{}) (bson.D, bool) {
	out := make(bson.D, 0, len(obj))
	for _, e := range obj {
		switch e.Key {
		case "$set", "$unset", "$push":
			kept := filterModifierValueExclude(e.Value, fields)
			if len(kept) == 0 {
				continue
			}
			out = append(out, bson.E{Key: e.Key, Value: kept})
		default:
			out = append(out, e)
		}
	}
	return out, len(out) == 0
}

func filterModifierValueExclude(val interface{}, fields map[string]struct{}) bson.M {
	kept := bson.M{}
	switch v := val.(type) {
	case bson.M:
		for k, mv := range v {
			if _, ok := fields[firstComponent(k)]; !ok {
				kept[k] = mv
			}
		}
	case bson.D:
		for _, e := range v {
			if _, ok := fields[firstComponent(e.Key)]; !ok {
				kept[e.Key] = e.Value
			}
		}
	}
	return kept
}

// IndexSpecCovered reports whether every field the index depends on is whitelisted
// (all-or-nothing). _id is always preserved by the projection. See SDD 2026-09-22 §8.
func IndexSpecCovered(indexSpec bson.D, fields map[string]struct{}) bool {
	return indexFieldsPreserved(indexSpec, func(f string) bool {
		if f == "_id" {
			return true
		}
		_, ok := fields[f]
		return ok
	})
}

// IndexSpecAllowed reports whether no field the index depends on is blacklisted
// (dual of IndexSpecCovered): an index referencing any blacklisted field is skipped.
// _id is always preserved by the projection.
func IndexSpecAllowed(indexSpec bson.D, fields map[string]struct{}) bool {
	return indexFieldsPreserved(indexSpec, func(f string) bool {
		if f == "_id" {
			return true
		}
		_, ok := fields[f]
		return !ok
	})
}

// indexFieldsPreserved reports whether every field an index depends on survives the
// projection (preserved(field)==true). It checks the index key, the text-index weights
// and language_override, and the partial-index predicate. A partial predicate that
// references an excluded field — or that uses constructs we cannot evaluate equivalently
// after projection — makes the index unsafe (e.g. a unique {a:1} with
// partialFilterExpression {big:null} would reject valid projected documents), so the
// index is skipped.
func indexFieldsPreserved(indexSpec bson.D, preserved func(string) bool) bool {
	keyDoc, ok := oplog.GetKey(indexSpec, "key").(bson.D)
	if !ok {
		return false
	}
	// A text index's key is the internal {_fts:"text", _ftsx:1}; its real field
	// dependencies live in weights/language_override. An ordinary index may legally
	// use _ftsx as a real field, so only skip the pseudo keys for a genuine text index.
	isText := false
	for _, e := range keyDoc {
		if e.Key == "_fts" && e.Value == "text" {
			isText = true
		}
	}
	for _, e := range keyDoc {
		if e.Key == "_id" {
			continue
		}
		if isText && (e.Key == "_fts" || e.Key == "_ftsx") {
			continue
		}
		if !preserved(firstComponent(e.Key)) {
			return false
		}
	}
	if isText {
		if weights, ok := oplog.GetKey(indexSpec, "weights").(bson.D); ok {
			for _, e := range weights {
				if !preserved(firstComponent(e.Key)) {
					return false
				}
			}
		}
		// language_override names the per-document language field; excluding it
		// changes search semantics, so skip the index. Defaults to "language".
		langOverride := "language"
		if lo, ok := oplog.GetKey(indexSpec, "language_override").(string); ok && lo != "" {
			langOverride = lo
		}
		if !preserved(firstComponent(langOverride)) {
			return false
		}
	}
	if pred, ok := oplog.GetKey(indexSpec, "partialFilterExpression").(bson.D); ok {
		fields, ok := predicateFields(pred)
		if !ok {
			return false
		}
		for _, f := range fields {
			if !preserved(f) {
				return false
			}
		}
	}
	return true
}

// predicateFields extracts the top-level field paths referenced by a partial-index
// predicate, recursing through $and/$or/$nor. ok=false means the predicate uses a
// construct (e.g. $expr/$where) whose equivalence after projection cannot be proven,
// so the caller must skip the index conservatively.
func predicateFields(pred bson.D) (fields []string, ok bool) {
	for _, e := range pred {
		switch {
		case e.Key == "$and" || e.Key == "$or" || e.Key == "$nor":
			arr, isArr := e.Value.(bson.A)
			if !isArr {
				return nil, false
			}
			for _, item := range arr {
				sub, isD := item.(bson.D)
				if !isD {
					return nil, false
				}
				f, o := predicateFields(sub)
				if !o {
					return nil, false
				}
				fields = append(fields, f...)
			}
		case strings.HasPrefix(e.Key, "$"):
			return nil, false
		default:
			fields = append(fields, firstComponent(e.Key))
		}
	}
	return fields, true
}

// FieldFilter projects synced documents and indexes by a per-namespace top-level
// field whitelist or blacklist. Incremental (change stream) only. Each ns uses at
// most one mode (sanitize enforces mutual exclusion). It mutates log.Object in place
// and returns true to drop the event when nothing remains (mirrors OpTypeFilter's
// rewrite-and-maybe-drop pattern).
type FieldFilter struct {
	whitelist map[string]map[string]struct{}
	blacklist map[string]map[string]struct{}
}

func NewFieldFilter(whitelist, blacklist map[string]map[string]struct{}) *FieldFilter {
	return &FieldFilter{whitelist: whitelist, blacklist: blacklist}
}

func (f *FieldFilter) Filter(log *oplog.PartialLog) bool {
	if log.Operation == "c" {
		return f.filterCommand(log)
	}

	if fields, ok := f.whitelist[log.Namespace]; ok && len(fields) > 0 {
		f.guardDocumentKey(log, fields, false)
		drop := f.filterWhitelist(log, fields)
		if !drop && (log.Operation == "i" || log.Operation == "u") {
			log.FieldFiltered = true // Object rewritten; cached Raw must be re-encoded
		}
		return drop
	}
	if fields, ok := f.blacklist[log.Namespace]; ok && len(fields) > 0 {
		f.guardDocumentKey(log, fields, true)
		drop := f.filterBlacklist(log, fields)
		if !drop && (log.Operation == "i" || log.Operation == "u") {
			log.FieldFiltered = true
		}
		return drop
	}
	return false
}

// guardDocumentKey halts the syncer if an insert/update/delete carries a documentKey
// field that the projection excludes. The source shard key travels in every documentKey
// (and is serialized to the wire even for inserts, whose Object is projected separately);
// if the source is sharded by an excluded field at runtime (after the startup check
// passed), the projected target document lacks that field and update/delete selectors
// would silently match nothing, while inserts would leak the excluded value via
// documentKey. Stop rather than diverge; the checkpoint does not advance (review #1066).
// Does not rely on DDL sync being enabled.
func (f *FieldFilter) guardDocumentKey(log *oplog.PartialLog, fields map[string]struct{}, blacklistMode bool) {
	var dk bson.D
	switch log.Operation {
	case "u":
		dk = log.Query
	case "d":
		if err := log.MaterializeObject(); err != nil {
			l.Logger.Panicf("field filter: cannot materialize delete documentKey in ns[%s]: %v; "+
				"stopping rather than skip the shard-key guard", log.Namespace, err)
		}
		dk = log.Object
	case "i":
		dk = log.DocumentKey
	default:
		return
	}
	for _, e := range dk {
		top := firstComponent(e.Key)
		if top == "_id" {
			continue
		}
		_, listed := fields[top]
		excluded := listed
		if !blacklistMode {
			excluded = !listed
		}
		if excluded {
			l.Logger.Panicf("field filter: %s documentKey field[%s] in ns[%s] is excluded by the projection; "+
				"the source may have been sharded by an excluded field at runtime; stopping to avoid silent data divergence",
				log.Operation, e.Key, log.Namespace)
		}
	}
}

func (f *FieldFilter) filterWhitelist(log *oplog.PartialLog, fields map[string]struct{}) bool {
	switch log.Operation {
	case "i":
		if err := log.MaterializeObject(); err != nil {
			l.Logger.Errorf("FieldFilter materialize object failed ns[%v]: %v", log.Namespace, err)
			return false
		}
		log.Object = ProjectDocument(log.Object, fields)
		return false
	case "u":
		if err := log.MaterializeObject(); err != nil {
			l.Logger.Errorf("FieldFilter materialize object failed ns[%v]: %v", log.Namespace, err)
			return false
		}
		if log.ObjectHasPrefix("$") {
			newObj, empty := FilterModifiers(log.Object, fields)
			if empty {
				return true
			}
			log.Object = newObj
			return false
		}
		log.Object = ProjectDocument(log.Object, fields)
		return false
	default: // "d" delete, "n" noop, others: leave untouched
		return false
	}
}

func (f *FieldFilter) filterBlacklist(log *oplog.PartialLog, fields map[string]struct{}) bool {
	switch log.Operation {
	case "i":
		if err := log.MaterializeObject(); err != nil {
			l.Logger.Errorf("FieldFilter materialize object failed ns[%v]: %v", log.Namespace, err)
			return false
		}
		log.Object = ExcludeDocument(log.Object, fields)
		return false
	case "u":
		if err := log.MaterializeObject(); err != nil {
			l.Logger.Errorf("FieldFilter materialize object failed ns[%v]: %v", log.Namespace, err)
			return false
		}
		if log.ObjectHasPrefix("$") {
			newObj, empty := FilterModifiersExclude(log.Object, fields)
			if empty {
				return true
			}
			log.Object = newObj
			return false
		}
		log.Object = ExcludeDocument(log.Object, fields)
		return false
	default: // "d" delete, "n" noop, others: leave untouched
		return false
	}
}

// filterCommand only handles createIndexes; all other commands pass through.
// change stream emits createIndexes on ns "db.$cmd", so rebuild the collection
// namespace from the command value to look up the whitelist/blacklist.
func (f *FieldFilter) filterCommand(log *oplog.PartialLog) bool {
	if err := log.MaterializeObject(); err != nil {
		l.Logger.Errorf("FieldFilter materialize object failed ns[%v]: %v", log.Namespace, err)
		return false
	}
	command, found := oplog.ExtraCommandName(log.Object)
	if !found || command != "createIndexes" {
		return false
	}
	coll, ok := oplog.GetKey(log.Object, "createIndexes").(string)
	if !ok {
		return false
	}
	db := strings.SplitN(log.Namespace, ".", 2)[0]
	ns := db + "." + coll

	var keep func(bson.D) bool
	if fields, ok := f.whitelist[ns]; ok && len(fields) > 0 {
		keep = func(spec bson.D) bool { return IndexSpecCovered(spec, fields) }
	} else if fields, ok := f.blacklist[ns]; ok && len(fields) > 0 {
		keep = func(spec bson.D) bool { return IndexSpecAllowed(spec, fields) }
	} else {
		return false
	}

	indexes, ok := oplog.GetKey(log.Object, "indexes").(bson.A)
	if !ok {
		return false
	}
	remain := make(bson.A, 0, len(indexes))
	for _, ele := range indexes {
		spec, ok := ele.(bson.D)
		if !ok {
			remain = append(remain, ele) // unknown shape, keep
			continue
		}
		if keep(spec) {
			remain = append(remain, ele)
		}
	}
	oplog.SetFiled(log.Object, "indexes", remain)
	log.FieldFiltered = true // indexes rewritten; cached Raw must be re-encoded
	return len(remain) == 0
}
