package filter

import (
	"fmt"
	"reflect"
	"regexp"
	"strings"
	"unicode/utf8"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/alibaba/MongoShake/v2/oplog"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

// OplogFilter include: AutologousFilter, NamespaceFilter, GidFilter, NoopFilter, DDLFilter
type OplogFilter interface {
	Filter(log *oplog.PartialLog) bool
}

type OplogFilterChain []OplogFilter

func (chain OplogFilterChain) IterateFilter(log *oplog.PartialLog) bool {
	for _, filter := range chain {
		if filter.Filter(log) {
			l.Logger.Debugf("%v filter oplog[%v]", reflect.TypeOf(filter), log)
			return true
		}
	}
	return false
}

// OpTypeFilter filters oplogs by oplog op type instead of only command oplogs.
type OpTypeFilter struct {
	opTypeMp map[string]struct{}
}

// NewOpTypeFilter trusts sanitize to provide normalized op type values.
func NewOpTypeFilter(opTypes []string) *OpTypeFilter {
	mp := make(map[string]struct{}, len(opTypes))
	for _, opType := range opTypes {
		if opType == "" {
			continue
		}
		mp[opType] = struct{}{}
	}
	return &OpTypeFilter{
		opTypeMp: mp,
	}
}

func (filter *OpTypeFilter) Filter(log *oplog.PartialLog) bool {
	if len(filter.opTypeMp) == 0 {
		return false
	}

	operation := log.Operation
	// Command oplogs require a dedicated path:
	//
	//  1. Non-`c` operations keep the original behavior and are filtered only by
	//     their top-level `op`.
	//  2. If the current oplog is `c` and `filter.op_types=c` is configured, keep
	//     filtering the whole command oplog by its top-level `op`.
	//  3. Only when `c` is not configured, but one of `i/u/d` is configured and
	//     the command is `applyOps`, do we rewrite matching inner DML ops. This
	//     keeps top-level `c` filtering higher priority than partial `applyOps`
	//     rewriting.
	_, topLevelMatched := filter.opTypeMp[operation]
	if operation != "c" || topLevelMatched {
		return topLevelMatched
	}

	if !filter.hasApplyOpsDMLFilter() {
		return false
	}

	command, found := oplog.ExtraCommandName(log.Object)
	if !found || command != "applyOps" {
		return false
	}

	remainOps, filteredCount, ok := filter.filterApplyOpsDML(log.Object)
	if !ok {
		return false
	}

	oplog.SetFiled(log.Object, "applyOps", remainOps)
	drop := len(remainOps) == 0 && dropEmptyApplyOps(log)
	l.Logger.Infof("OpTypeFilter filtered %d inner applyOps ops, drop oplog?[%v]",
		filteredCount, drop)
	// full payload can be huge (whole transaction documents); debug only.
	l.Logger.Debugf("OpTypeFilter applyOps after reorganize: %v", log.Object)
	return drop
}

// Empty transaction applyOps still carry prepare/partial/final state. Keep the
// envelope so the buffer can distinguish a filtered transaction from missing
// history. Vectored inserts and non-transaction applyOps retain their drop rule.
func dropEmptyApplyOps(log *oplog.PartialLog) bool {
	meta, err := oplog.NewTxnMeta(log.ParsedLog)
	return err == nil && !meta.IsTxn()
}

// hasApplyOpsDMLFilter reports whether inner applyOps rewriting is relevant for
// the current filter configuration.
func (filter *OpTypeFilter) hasApplyOpsDMLFilter() bool {
	for _, op := range []string{"i", "u", "d"} {
		if _, ok := filter.opTypeMp[op]; ok {
			return true
		}
	}

	return false
}

// filterApplyOpsDML removes matching DML ops inside applyOps and returns the
// remaining inner ops.
func (filter *OpTypeFilter) filterApplyOpsDML(logObject bson.D) (bson.A, int, bool) {
	ops, err := oplog.NormalizeApplyOps(logObject)
	if err != nil {
		l.Logger.Errorf("normalize applyOps failed: %v. log:%+v", err, logObject)
		return nil, 0, false
	}

	remainOps := make(bson.A, 0, len(ops))
	filteredCount := 0
	for _, ele := range ops {
		innerOperation, ok := oplog.GetKey(ele, "op").(string)
		if !ok {
			l.Logger.Warnf("OpTypeFilter meets illegal applyOps inner op: %v", ele)
			return nil, 0, false
		}

		if filter.shouldFilterApplyOpsInnerOp(innerOperation) {
			l.Logger.Debugf("OpTypeFilter filter inner %s op in applyOps: %v", innerOperation, ele)
			filteredCount++
			continue
		}

		remainOps = append(remainOps, ele)
	}

	return remainOps, filteredCount, true
}

// shouldFilterApplyOpsInnerOp reports whether the given inner applyOps op
// should be filtered by the current DML filter configuration.
func (filter *OpTypeFilter) shouldFilterApplyOpsInnerOp(operation string) bool {
	switch operation {
	case "i", "u", "d":
		_, ok := filter.opTypeMp[operation]
		return ok
	default:
		return false
	}
}

type GidFilter struct {
	gidMp map[string]struct{}
}

func NewGidFilter(gids []string) *GidFilter {
	mp := make(map[string]struct{}, len(gids))
	for _, gid := range gids {
		mp[gid] = struct{}{}
	}
	return &GidFilter{
		gidMp: mp,
	}
}

func (filter *GidFilter) Filter(log *oplog.PartialLog) bool {
	// filter OplogGlobalId from others
	if len(filter.gidMp) == 0 {
		// all pass if gid map is empty
		return false
	}
	if _, ok := filter.gidMp[log.Gid]; ok {
		// should match if gid map isn't empty
		return false
	}
	return true
}

type AutologousFilter struct {
}

func (filter *AutologousFilter) Filter(log *oplog.PartialLog) bool {

	// Filter out unnecessary commands
	operation, found := oplog.ExtraCommandName(log.Object)
	if found {
		if oplog.IsNeedFilterCommand(operation) {
			return true
		}
	}

	// special case for txn oplog with inner ops for 'config.system.sessions'
	if log.Namespace == "admin.$cmd" && operation == "applyOps" {
		ns, err := oplog.ExtractInnerNs(&log.ParsedLog)
		if err != nil {
			l.Logger.Warnf("ExtractInnerNs meets error:%v", err)
			return false
		}
		if ns == "config.system.sessions" || ns == "config.system.preimages" {
			return true
		}
	}

	return filter.FilterNs(log.Namespace)
}

type NoopFilter struct {
}

func (filter *NoopFilter) Filter(log *oplog.PartialLog) bool {
	return log.Operation == "n"
}

type DDLFilter struct {
}

func (filter *DDLFilter) Filter(log *oplog.PartialLog) bool {
	operation, _ := oplog.ExtraCommandName(log.Object)
	return log.Operation == "c" && operation != "applyOps" || oplog.IsLegacyIndexNamespace(log.Namespace)
}

type MigrateFilter struct {
}

func (filter *MigrateFilter) Filter(log *oplog.PartialLog) bool {
	return log.FromMigrate
}

// NamespaceFilter
// because regexp use the default perl engine which is not support inverse match, so use two rules to match
type NamespaceFilter struct {
	whiteRule        *regexp.Regexp
	blackRule        *regexp.Regexp
	invalidWhiteRule bool
	whiteDBRuleMap   map[string]bool
}

// decodeNamespaceEscapes resolves the escapes that collector.conf cannot carry
// verbatim. The loader reads line by line, trims spaces from both ends of a value
// and from every @@ line, and does not process escapes. So a trailing space is
// silently dropped (selecting a different collection) and a newline breaks line
// parsing outright, while MongoDB accepts both in a namespace. \xHH names any
// byte losslessly; \n \t \r are shorthands and \\ is a literal backslash.
// Anything else keeps its backslash and is matched literally.
func decodeNamespaceEscapes(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+1 < len(s) {
			if s[i+1] == 'x' && i+3 < len(s) {
				hi, okHi := hexDigit(s[i+2])
				lo, okLo := hexDigit(s[i+3])
				if okHi && okLo {
					b.WriteByte(hi<<4 | lo)
					i += 3
					continue
				}
			}
			var decoded byte
			known := true
			switch s[i+1] {
			case '\\':
				decoded = '\\'
			case 'n':
				decoded = '\n'
			case 't':
				decoded = '\t'
			case 'r':
				decoded = '\r'
			default:
				known = false
			}
			if known {
				b.WriteByte(decoded)
				i++
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func hexDigit(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

// convert input namespace filter to regex string
// entries are literal namespaces, not patterns: MongoDB accepts collection names
// containing regex metacharacters, so each entry is quoted before being joined.
// e.g., namespace-filter = []string{"db1", "db2.collection2"}
// return: ^(db1|db2\.collection2)$|^(db1\.|db2\.collection2\.).*$
func convertToRule(input []string) string {
	if len(input) == 0 {
		return ""
	}

	quoted := make([]string, len(input))
	quotedWithPrefix := make([]string, len(input))
	for i, s := range input {
		name := decodeNamespaceEscapes(s)
		quoted[i] = regexp.QuoteMeta(name)
		quotedWithPrefix[i] = regexp.QuoteMeta(name + ".")
	}

	return fmt.Sprintf("^(%s)$|^(%s).*$", strings.Join(quoted, "|"), strings.Join(quotedWithPrefix, "|"))
}

func covertToWhiteDBRule(input []string) map[string]bool {
	whiteDBRuleMap := map[string]bool{}
	for _, ns := range input {
		// decode first, so the $cmd exception keys match the same names the rules do
		db := strings.SplitN(decodeNamespaceEscapes(ns), ".", 2)[0]
		whiteDBRuleMap[db] = true
	}
	return whiteDBRuleMap
}

func compileNamespaceRule(input []string) (*regexp.Regexp, error) {
	rule := convertToRule(input)
	if rule == "" {
		return nil, nil
	}
	return regexp.Compile(rule)
}

// ValidateNamespaceEntries reports the first entry that cannot name a namespace.
// All entries share one pattern, so a single uncompileable entry would otherwise
// disable the whole list — and the blacklist ignores compile errors, silently
// dropping protection for every other entry. \xHH can produce a lone byte that is
// not valid UTF-8 (e.g. \xE9 rather than \xC3\xA9), so check the decoded form.
// SanitizeOptions calls this before leader election so a standby rejects the
// config while it can still be fixed, rather than failing at failover.
func ValidateNamespaceEntries(input []string) error {
	for _, entry := range input {
		if decoded := decodeNamespaceEscapes(entry); !utf8.ValidString(decoded) {
			return fmt.Errorf("entry [%s] is not valid UTF-8 after decoding; "+
				"use \\xHH per byte of the UTF-8 encoding (e.g. \\xC3\\xA9 for é)", entry)
		}
	}
	return nil
}

func rejectUndecodableEntries(list string, input []string) {
	if err := ValidateNamespaceEntries(input); err != nil {
		l.Logger.Panicf("filter.namespace.%s %v", list, err)
	}
}

func NewNamespaceFilter(white, black []string) *NamespaceFilter {
	rejectUndecodableEntries("white", white)
	rejectUndecodableEntries("black", black)

	// Compile once per filter instead of once per namespace. Preserve the
	// previous MatchString error handling: invalid patterns match nothing.
	whiteRule, whiteErr := compileNamespaceRule(white)
	blackRule, _ := compileNamespaceRule(black)
	whiteDBRuleMap := covertToWhiteDBRule(white)

	return &NamespaceFilter{
		whiteRule:        whiteRule,
		blackRule:        blackRule,
		invalidWhiteRule: whiteErr != nil,
		whiteDBRuleMap:   whiteDBRuleMap,
	}
}

func (filter *NamespaceFilter) Filter(log *oplog.PartialLog) bool {
	var result bool

	l.Logger.Debugf("NamespaceFilter check oplog:%v", log.ObjectValue())

	db := strings.SplitN(log.Namespace, ".", 2)[0]
	if log.Operation != "c" {
		// DML
		// {"op" : "i", "ns" : "my.system.indexes", "o" : { "v" : 2, "key" : { "date" : 1 }, "name" : "date_1", "ns" : "my.tbl", "expireAfterSeconds" : 3600 }
		if oplog.IsLegacyIndexNamespace(log.Namespace) {
			// DDL: change log.Namespace to ns of object, in order to do filter with real namespace
			ns := log.Namespace
			indexNS, ok := log.ObjectKey("ns").(string)
			if !ok || indexNS == "" {
				// Keep malformed records on the execution path, which reports the error
				// without acknowledging or silently filtering them.
				l.Logger.Errorf("legacy index oplog has invalid ns: %v", log.ObjectValue())
				return false
			}
			log.Namespace = indexNS
			result = filter.filter(log)
			log.Namespace = ns
		} else {
			result = filter.filter(log)
		}
		return result
	} else {
		// DDL
		operation, found := oplog.ExtraCommandName(log.Object)
		if !found {
			l.Logger.Warnf("extraCommandName meets type[%s] which is not implemented, ignore!", operation)
			return false
		}

		switch operation {
		// startIndexBuild,abortIndexBuild,commitIndexBuild waw introduced in 4.4, first two command are ignored
		// commitIndexBuild may have multi indexes which need change to CreateIndexes command
		case "startIndexBuild":
			fallthrough
		case "abortIndexBuild":
			return true
		case "commitIndexBuild":
			fallthrough
		case "create":
			fallthrough
		case "createIndexes":
			fallthrough
		case "collMod":
			fallthrough
		case "drop":
			fallthrough
		case "deleteIndex":
			fallthrough
		case "deleteIndexes":
			fallthrough
		case "dropIndex":
			fallthrough
		case "dropIndexes":
			fallthrough
		case "convertToCapped":
			fallthrough
		case "emptycapped":
			col, ok := oplog.GetKey(log.Object, operation).(string)
			if !ok {
				l.Logger.Warnf("extraCommandName meets illegal %v oplog %v, ignore!", operation, log.Object)
				return false
			}
			log.Namespace = fmt.Sprintf("%s.%s", db, col)
			return filter.filter(log)
		case "renameCollection":
			// { "renameCollection" : "my.tbl", "to" : "my.my", "stayTemp" : false, "dropTarget" : false }
			ns, ok := oplog.GetKey(log.Object, operation).(string)
			if !ok {
				l.Logger.Warnf("extraCommandName meets illegal %v oplog %v, ignore!", operation, log.Object)
				return false
			}
			log.Namespace = ns
			return filter.filter(log)
		case "applyOps":
			// parse and reorganize all inner ops within the transaction,
			// also handle vectored insert oplog format with {multiOpType:1} introduced in 8.0
			ops, err := oplog.NormalizeApplyOps(log.Object)
			if err != nil {
				l.Logger.Errorf("normalize applyOps failed: %v. log:%+v", err, log.Object)
				return false
			}
			var remainOps bson.A

			isVectoredInsert := false
			if log.MultiOpType != nil && *log.MultiOpType == 1 {
				isVectoredInsert = true
			}
			for _, ele := range ops {
				innerNs := oplog.GetKey(ele, "ns").(string)
				if filter.FilterNs(innerNs) {
					if isVectoredInsert {
						l.Logger.Infof("filter vectored insert ops with ns:%v in o.applyOps oplog", innerNs)
						return true
					}
					l.Logger.Infof("filter inner op with ns:%v in applyOps txn", innerNs)
					continue
				} else {
					remainOps = append(remainOps, ele)
				}
			}
			oplog.SetFiled(log.Object, "applyOps", remainOps)
			drop := len(remainOps) == 0 && dropEmptyApplyOps(log)
			if len(remainOps) == 0 {
				l.Logger.Infof("NamespaceFilter applyOps has no selected ops, drop oplog?[%v]", drop)
			} else {
				// partial/kept inner ops is the steady-state path; keep it quiet.
				l.Logger.Debugf("NamespaceFilter applyOps remainOps[%d] inner ops", len(remainOps))
			}
			// full payload can be huge (whole transaction documents); debug only.
			l.Logger.Debugf("NamespaceFilter applyOps after reorganize: %v", log.Object)
			return drop
		default:
			// such as: dropDatabase
			return filter.filter(log)
		}
	}
}

func (filter *NamespaceFilter) filter(log *oplog.PartialLog) bool {
	return filter.FilterNs(log.Namespace)
}
