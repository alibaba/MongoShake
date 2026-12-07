package filter

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// metaNames are collection names containing regex metacharacters. All but
// "db.dollar$x" were verified to be accepted by MongoDB 7.0.48 via
// createCollection; MongoDB rejects "$" in collection names, so that one is a
// synthetic escaping probe rather than a name a server can hold.
var metaNames = []string{
	"db.logs[2026]",
	"db.logs[2026",
	"db.[a-",
	"db.bracket]",
	"db.coll(1)",
	"db.paren)",
	"db.a{2}",
	"db.a{2,1}",
	"db.brace}",
	"db.a+b",
	"db.plus+",
	"db.q?",
	"db.star*",
	"db.caret^x",
	"db.a|b",
	"db.dollar$x",
	"db.back\\slash",
	"db.trailing\\",
	"db.(?i)x",
	"db.a-b",
	"db.plain",
}

// TestNamespaceFilterLiteralMetacharacters pins the documented contract
// (conf/collector.conf: "目前不支持正则"): an entry matches itself, matches
// everything under it as a prefix, and does not match a longer sibling.
func TestNamespaceFilterLiteralMetacharacters(t *testing.T) {
	for _, name := range metaNames {
		t.Run(name, func(t *testing.T) {
			white := NewNamespaceFilter([]string{name}, nil)
			require.False(t, white.FilterNs(name), "whitelist must keep the exact name")
			require.False(t, white.FilterNs(name+".sub"), "whitelist must keep the prefix")
			require.True(t, white.FilterNs(name+"X"), "whitelist must reject the longer sibling")

			black := NewNamespaceFilter(nil, []string{name})
			require.True(t, black.FilterNs(name), "blacklist must block the exact name")
			require.True(t, black.FilterNs(name+".sub"), "blacklist must block the prefix")
			require.False(t, black.FilterNs(name+"X"), "blacklist must not block the longer sibling")
		})
	}
}

// TestNamespaceFilterLiteralDatabaseNames covers metacharacters in the database
// part, including the literal whiteDBRuleMap path used for the .$cmd exception.
// MongoDB rejects "\" in database names, so "my\\db" is a synthetic escaping
// probe; the others were accepted by 7.0.48.
func TestNamespaceFilterLiteralDatabaseNames(t *testing.T) {
	dbs := []string{"my[db", "my(db", "my+db", "my|db", "my{db", "my*db", "my\\db"}
	for _, db := range dbs {
		t.Run(db, func(t *testing.T) {
			white := NewNamespaceFilter([]string{db}, nil)
			require.False(t, white.FilterNs(db+".coll"), "database entry must keep its collections")
			require.False(t, white.FilterNs(db+".$cmd"), "database entry must keep its $cmd")
			require.True(t, white.FilterNs(db+"X.coll"), "database entry must reject a longer sibling db")

			black := NewNamespaceFilter(nil, []string{db})
			require.True(t, black.FilterNs(db+".coll"), "database blacklist must block its collections")
			require.False(t, black.FilterNs(db+"X.coll"), "database blacklist must not block a sibling db")
		})
	}
}

// TestNamespaceFilterAlternationBreakout is the regression for a user-supplied
// "|" acting as a top-level branch inside the generated alternation group,
// which used to widen a whitelist into a prefix catch-all across databases.
func TestNamespaceFilterAlternationBreakout(t *testing.T) {
	white := NewNamespaceFilter([]string{"app.a|b"}, nil)
	require.False(t, white.FilterNs("app.a|b"), "the literal name itself must pass")
	require.True(t, white.FilterNs("app.aSECRET"), "must not widen to a prefix catch-all")
	require.True(t, white.FilterNs("app.a"), "must not match a shorter sibling")
	require.True(t, white.FilterNs("app.other"), "unrelated collection must stay filtered")
	require.True(t, white.FilterNs("b.c"), "must not leak into another database")

	black := NewNamespaceFilter(nil, []string{"app.a|b"})
	require.True(t, black.FilterNs("app.a|b"), "the literal name itself must be blocked")
	require.False(t, black.FilterNs("app.aSECRET"), "must not widen the blacklist")
	require.False(t, black.FilterNs("b.c"), "must not block another database")

	mixed := NewNamespaceFilter([]string{"x.y|z", "app.orders"}, nil)
	require.False(t, mixed.FilterNs("app.orders"), "a later entry must still match")
	require.False(t, mixed.FilterNs("x.y|z"), "the literal pipe name must match")
	require.True(t, mixed.FilterNs("x.ySECRET"), "the pipe entry must not widen")
}

// TestNamespaceFilterMalformedEntryIsolation pins that one entry which is not a
// valid regex cannot disable the rest of the list: entries are joined into a
// single pattern, so an unescaped bracket used to break the whole list.
func TestNamespaceFilterMalformedEntryIsolation(t *testing.T) {
	badEntries := []string{"app.logs[2026", "app.a{2,1}", "app.[a-", "app.trailing\\"}
	for _, bad := range badEntries {
		t.Run(bad, func(t *testing.T) {
			white := NewNamespaceFilter([]string{"app.orders", "app.users", bad}, nil)
			require.False(t, white.FilterNs("app.orders"), "healthy entry must survive")
			require.False(t, white.FilterNs("app.users"), "healthy entry must survive")
			require.False(t, white.FilterNs(bad), "the malformed-looking name is a legal namespace")
			require.True(t, white.FilterNs("app.unrelated"), "whitelist must still reject outsiders")

			black := NewNamespaceFilter(nil, []string{"secret.a", "secret.b", bad})
			require.True(t, black.FilterNs("secret.a"), "healthy blacklist entry must survive")
			require.True(t, black.FilterNs("secret.b"), "healthy blacklist entry must survive")
			require.False(t, black.FilterNs("secret.unrelated"), "blacklist must not block everything")
		})
	}
}

// TestNamespaceFilterMultiRuleSemantics guards the alternation grouping in
// convertToRule. Every pre-existing case used at most one rule, so dropping the
// grouping parentheses left the whole package green while breaking prefix
// boundaries for multi-entry lists.
func TestNamespaceFilterMultiRuleSemantics(t *testing.T) {
	tests := []struct {
		name      string
		white     []string
		black     []string
		namespace string
		filtered  bool
	}{
		{name: "two rules first exact", white: []string{"gogo.test1", "gogo.test2"}, namespace: "gogo.test1"},
		{name: "two rules second exact", white: []string{"gogo.test1", "gogo.test2"}, namespace: "gogo.test2"},
		{name: "two rules first prefix", white: []string{"gogo.test1", "gogo.test2"}, namespace: "gogo.test1.archive"},
		{name: "two rules second prefix", white: []string{"gogo.test1", "gogo.test2"}, namespace: "gogo.test2.archive"},
		{name: "two rules first boundary", white: []string{"gogo.test1", "gogo.test2"}, namespace: "gogo.test1X", filtered: true},
		{name: "two rules second boundary", white: []string{"gogo.test1", "gogo.test2"}, namespace: "gogo.test2X", filtered: true},
		{name: "two rules outsider", white: []string{"gogo.test1", "gogo.test2"}, namespace: "gogo.test3", filtered: true},
		{name: "two rules black first boundary", black: []string{"gogo.test1", "gogo.test2"}, namespace: "gogo.test1X"},
		{name: "two rules black second boundary", black: []string{"gogo.test1", "gogo.test2"}, namespace: "gogo.test2X"},
		{name: "two rules black second exact", black: []string{"gogo.test1", "gogo.test2"}, namespace: "gogo.test2", filtered: true},
		{name: "three rules middle exact", white: []string{"a.one", "b.two", "c.three"}, namespace: "b.two"},
		{name: "three rules last prefix", white: []string{"a.one", "b.two", "c.three"}, namespace: "c.three.sub"},
		{name: "three rules boundary", white: []string{"a.one", "b.two", "c.three"}, namespace: "b.twoX", filtered: true},
		{name: "near miss prefixes exact short", white: []string{"p.q", "p.qr", "p.qs"}, namespace: "p.q"},
		{name: "near miss prefixes exact long", white: []string{"p.q", "p.qr", "p.qs"}, namespace: "p.qr"},
		{name: "near miss prefixes boundary", white: []string{"p.q", "p.qr", "p.qs"}, namespace: "p.qt", filtered: true},
		{name: "near miss prefixes deeper", white: []string{"p.q", "p.q.r"}, namespace: "p.q.r"},
		{name: "db and collection mixed", white: []string{"whole", "other.coll"}, namespace: "whole.anything"},
		{name: "db and collection mixed outsider", white: []string{"whole", "other.coll"}, namespace: "other.collX", filtered: true},
		{name: "duplicate entries", white: []string{"dup.a", "dup.a"}, namespace: "dup.a"},
		{name: "duplicate entries boundary", white: []string{"dup.a", "dup.a"}, namespace: "dup.aX", filtered: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := NewNamespaceFilter(tt.white, tt.black)
			require.Equal(t, tt.filtered, f.FilterNs(tt.namespace))
		})
	}
}

// TestConvertToRuleQuotesEntriesNotSeparators guards the implementation pitfall:
// quoting the joined string instead of each entry also escapes the "|"
// separators, which silently breaks every multi-entry list.
func TestConvertToRuleQuotesEntriesNotSeparators(t *testing.T) {
	rule := convertToRule([]string{"gogo.test1", "gogo.test2"})
	require.Equal(t, `^(gogo\.test1|gogo\.test2)$|^(gogo\.test1\.|gogo\.test2\.).*$`, rule)

	quoted := convertToRule([]string{"db.a|b"})
	require.Contains(t, quoted, `db\.a\|b`, "a user pipe must be escaped")

	f := NewNamespaceFilter([]string{"gogo.test1", "gogo.test2"}, nil)
	require.False(t, f.FilterNs("gogo.test1"))
	require.False(t, f.FilterNs("gogo.test2"))
	require.False(t, f.FilterNs("gogo.test2.archive"))
}

// TestConvertToRuleMetacharFreeUnchanged pins backwards compatibility: for
// entries without metacharacters the generated pattern must stay byte-identical
// to the historical dot-escaping formula.
func TestConvertToRuleMetacharFreeUnchanged(t *testing.T) {
	legacy := func(input []string) string {
		if len(input) == 0 {
			return ""
		}
		withPrefix := make([]string, len(input))
		for i, s := range input {
			withPrefix[i] = s + "."
		}
		return fmt.Sprintf("^(%s)$|^(%s).*$",
			strings.Replace(strings.Join(input, "|"), ".", `\.`, -1),
			strings.Replace(strings.Join(withPrefix, "|"), ".", `\.`, -1))
	}

	names := []string{
		"db", "db.coll", "my-db", "my_db", "db.coll_2", "DB.COLL", "db123",
		"a.b.c", "中文.表", "db.coll-name", "x", "db.a-b_c", "ns.with.many.dots",
		"123.456", "db.coll ", " db.coll",
	}
	for _, n := range names {
		for _, set := range [][]string{{n}, {n, "other.coll"}, {"a", n, "b.c"}} {
			require.Equal(t, legacy(set), convertToRule(set), "rule set %v", set)
		}
	}
	require.Equal(t, "", convertToRule(nil))
	require.Equal(t, "", convertToRule([]string{}))
}

// TestNamespaceFilterLiteralSweep is a generated sweep: every name must behave
// as a literal in both directions, for single-entry and multi-entry lists.
func TestNamespaceFilterLiteralSweep(t *testing.T) {
	for _, name := range metaNames {
		for _, list := range [][]string{{name}, {name, "zz.unrelated"}, {"zz.unrelated", name}} {
			white := NewNamespaceFilter(list, nil)
			require.False(t, white.FilterNs(name), "white %v exact", list)
			require.False(t, white.FilterNs(name+".sub"), "white %v prefix", list)
			require.True(t, white.FilterNs(name+"X"), "white %v boundary", list)

			black := NewNamespaceFilter(nil, list)
			require.True(t, black.FilterNs(name), "black %v exact", list)
			require.True(t, black.FilterNs(name+".sub"), "black %v prefix", list)
			require.False(t, black.FilterNs(name+"X"), "black %v boundary", list)
		}
	}
}

// TestNamespaceFilterSpecialNamespaceLiteral covers the time-series and $cmd
// wrappers when the logical collection name contains metacharacters.
func TestNamespaceFilterSpecialNamespaceLiteral(t *testing.T) {
	const logical = "db.logs[2026]"
	bucket := "db.system.buckets.logs[2026]"

	white := NewNamespaceFilter([]string{logical}, nil)
	require.False(t, white.FilterNs(bucket), "bucket must resolve to the whitelisted logical name")
	require.False(t, white.FilterNs("db.$cmd"), "$cmd exception uses the literal database map")
	require.True(t, white.FilterNs("db.system.buckets.logs[2026]X"), "bucket boundary must hold")
	require.False(t, white.FilterNs("other.system.views"), "system.views always passes")

	black := NewNamespaceFilter(nil, []string{logical})
	require.True(t, black.FilterNs(bucket), "bucket must resolve to the blacklisted logical name")
	require.False(t, black.FilterNs("db.system.buckets.logs[2026]X"), "bucket boundary must hold")
}

// TestNamespaceFilterPrefixIsAnchored pins that the prefix arm is anchored at
// the start: an entry must never match as a suffix of a longer namespace.
func TestNamespaceFilterPrefixIsAnchored(t *testing.T) {
	white := NewNamespaceFilter([]string{"app.orders"}, nil)
	require.False(t, white.FilterNs("app.orders"))
	require.False(t, white.FilterNs("app.orders.archive"))
	require.True(t, white.FilterNs("myapp.orders.archive"), "entry must not match as a suffix")
	require.True(t, white.FilterNs("xapp.orders"), "entry must not match as a suffix")
	require.True(t, white.FilterNs("other.app.orders"), "entry must not match mid-namespace")

	black := NewNamespaceFilter(nil, []string{"app.orders"})
	require.True(t, black.FilterNs("app.orders"))
	require.True(t, black.FilterNs("app.orders.archive"))
	require.False(t, black.FilterNs("myapp.orders.archive"), "blacklist must not match as a suffix")
	require.False(t, black.FilterNs("other.app.orders"), "blacklist must not match mid-namespace")

	multi := NewNamespaceFilter([]string{"x.one", "app.orders"}, nil)
	require.True(t, multi.FilterNs("myapp.orders.archive"), "anchoring must hold for every entry")
	require.False(t, multi.FilterNs("app.orders.archive"))

	meta := NewNamespaceFilter([]string{"app.a+b"}, nil)
	require.False(t, meta.FilterNs("app.a+b"))
	require.True(t, meta.FilterNs("xapp.a+b"), "anchoring must hold for quoted entries")
}

// TestNamespaceFilterInvalidUTF8Entry pins the diagnostic, not just the failure:
// the operator must be told WHICH entry and WHICH list is at fault, otherwise a
// long list is unactionable. The silent behaviour this test used to assert is
// gone — an uncompileable entry disabled the whole list, and the blacklist
// ignored compile errors entirely.
func TestNamespaceFilterInvalidUTF8Entry(t *testing.T) {
	const bad = "db.bad\xffname"

	var msg string
	func() {
		defer func() {
			if r := recover(); r != nil {
				msg = fmt.Sprint(r)
			}
		}()
		NewNamespaceFilter(nil, []string{"secret.coll", bad})
	}()
	require.Contains(t, msg, "filter.namespace.black", "the message must name the list")
	require.Contains(t, msg, bad, "the message must name the offending entry")
	require.Contains(t, msg, `\xC3\xA9`, "the message must point at the correct encoding")

	healthy := NewNamespaceFilter([]string{"good.coll"}, nil)
	require.False(t, healthy.FilterNs("good.coll"), "a valid list is unaffected")
}

// TestNamespaceFilterControlCharEscapes covers names the line-based config
// loader cannot carry verbatim. MongoDB accepts a real newline in a collection
// name, but a literal newline in collector.conf breaks line parsing and an @@
// list splits it into two entries, so `\n` is the only expressible form. It must
// keep naming the real-newline collection, as it did before entries were quoted.
func TestNamespaceFilterControlCharEscapes(t *testing.T) {
	tests := []struct {
		name      string
		entry     string
		namespace string
		blocked   bool
	}{
		{name: "newline escape names the real newline", entry: `db.foo\nbar`, namespace: "db.foo\nbar", blocked: true},
		{name: "newline escape prefix", entry: `db.foo\nbar`, namespace: "db.foo\nbar.sub", blocked: true},
		{name: "newline escape boundary", entry: `db.foo\nbar`, namespace: "db.foo\nbarX", blocked: false},
		{name: "newline escape is not the literal backslash name", entry: `db.foo\nbar`, namespace: `db.foo\nbar`, blocked: false},
		{name: "escaped backslash names the literal backslash", entry: `db.foo\\nbar`, namespace: `db.foo\nbar`, blocked: true},
		{name: "tab escape", entry: `db.foo\tbar`, namespace: "db.foo\tbar", blocked: true},
		{name: "carriage return escape", entry: `db.foo\rbar`, namespace: "db.foo\rbar", blocked: true},
		{name: "unknown escape stays literal", entry: `db.foo\dbar`, namespace: `db.foo\dbar`, blocked: true},
		{name: "unknown escape is not a regex class", entry: `db.logs\d`, namespace: "db.logs7", blocked: false},
		{name: "trailing lone backslash is literal", entry: `db.foo\`, namespace: `db.foo\`, blocked: true},
		{name: "two escapes in one entry", entry: `db.a\nb\tc`, namespace: "db.a\nb\tc", blocked: true},
		{name: "two escapes are not the literal form", entry: `db.a\nb\tc`, namespace: `db.a\nb\tc`, blocked: false},
		{name: "three escapes in one entry", entry: `db.a\nb\tc\rd`, namespace: "db.a\nb\tc\rd", blocked: true},
		{name: "escaped backslash then n stays literal", entry: `db.a\\nb`, namespace: `db.a\nb`, blocked: true},
		{name: "form feed is not decoded", entry: `db.a\fbar`, namespace: `db.a\fbar`, blocked: true},
		{name: "form feed escape is not a form feed", entry: `db.a\fbar`, namespace: "db.a\fbar", blocked: false},
		{name: "uppercase N is not decoded", entry: `db.a\Nbar`, namespace: `db.a\Nbar`, blocked: true},
		{name: "uppercase N is not a newline", entry: `db.a\Nbar`, namespace: "db.a\nbar", blocked: false},
		{name: "escaped dot stays literal", entry: `db.a\.b`, namespace: `db.a\.b`, blocked: true},
		{name: "escaped dot is not a dot", entry: `db.a\.b`, namespace: "db.a.b", blocked: false},
		{name: "escaped bracket stays literal", entry: `db.a\[b`, namespace: `db.a\[b`, blocked: true},
		{name: "escaped bracket is not a bracket", entry: `db.a\[b`, namespace: "db.a[b", blocked: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			black := NewNamespaceFilter(nil, []string{tt.entry})
			require.Equal(t, tt.blocked, black.FilterNs(tt.namespace), "blacklist")
			white := NewNamespaceFilter([]string{tt.entry}, nil)
			require.Equal(t, !tt.blocked, white.FilterNs(tt.namespace), "whitelist is the mirror")
		})
	}
}

// TestNamespaceFilterDatabaseLevelCannotCoverNewline pins why the escape is
// needed at all: the prefix arm uses `.*`, which does not match a newline, so
// blacklisting the whole database does not cover such a collection.
func TestNamespaceFilterDatabaseLevelCannotCoverNewline(t *testing.T) {
	dbLevel := NewNamespaceFilter(nil, []string{"db"})
	require.False(t, dbLevel.FilterNs("db.foo\nbar"), "a database-level entry cannot cover a newline name")
	require.True(t, dbLevel.FilterNs("db.plain"), "it still covers ordinary names")
}

// TestNamespaceFilterEscapedDatabaseCmd pins that the $cmd exception keys are
// decoded the same way the rules are. MongoDB accepts control characters in
// database names too, so an escaped database entry must still admit its $cmd
// namespace — otherwise DDL such as dropDatabase is silently dropped.
func TestNamespaceFilterEscapedDatabaseCmd(t *testing.T) {
	white := NewNamespaceFilter([]string{`rvdb\nx.c1`}, nil)
	require.False(t, white.FilterNs("rvdb\nx.c1"), "the collection itself passes")
	require.False(t, white.FilterNs("rvdb\nx.$cmd"), "its $cmd must pass too")

	tab := NewNamespaceFilter([]string{`rvdb\tx.c1`}, nil)
	require.False(t, tab.FilterNs("rvdb\tx.$cmd"), "tab-escaped database $cmd must pass")

	plain := NewNamespaceFilter([]string{"plain.c1"}, nil)
	require.False(t, plain.FilterNs("plain.$cmd"), "ordinary databases are unaffected")
	require.True(t, plain.FilterNs("other.$cmd"), "unrelated databases stay filtered")
}

// TestNamespaceFilterHexEscapes covers characters the loader strips rather than
// mangles: it trims spaces from both ends of a value and from every @@ line, so a
// name with a leading or trailing space cannot be written literally — writing it
// selects a DIFFERENT collection. \xHH is the lossless form.
func TestNamespaceFilterHexEscapes(t *testing.T) {
	tests := []struct {
		name      string
		entry     string
		namespace string
		blocked   bool
	}{
		{name: "trailing space via hex", entry: `db.plain\x20`, namespace: "db.plain ", blocked: true},
		{name: "trailing space hex does not hit the plain name", entry: `db.plain\x20`, namespace: "db.plain", blocked: false},
		{name: "leading space via hex", entry: "db.\\x20lead", namespace: "db. lead", blocked: true},
		{name: "leading space hex does not hit the trimmed name", entry: "db.\\x20lead", namespace: "db.lead", blocked: false},
		{name: "hex tab equals backslash t", entry: `db.a\x09b`, namespace: "db.a\tb", blocked: true},
		{name: "hex newline equals backslash n", entry: `db.a\x0ab`, namespace: "db.a\nb", blocked: true},
		{name: "hex numeric digits", entry: `db.plain\x20`, namespace: "db.plain ", blocked: true},
		{name: "hex uppercase letter digit", entry: `db.a\x0Ab`, namespace: "db.a\nb", blocked: true},
		{name: "hex lowercase letter digit", entry: `db.a\x0ab`, namespace: "db.a\nb", blocked: true},
		{name: "two hex escapes in one entry", entry: `db.a\x20b\x20`, namespace: "db.a b ", blocked: true},
		{name: "hex mixed with backslash n", entry: `db.a\x20b\nc`, namespace: "db.a b\nc", blocked: true},
		{name: "incomplete hex stays literal", entry: `db.a\x2`, namespace: `db.a\x2`, blocked: true},
		{name: "incomplete hex is not a space", entry: `db.a\x2`, namespace: "db.a\x02", blocked: false},
		{name: "non hex digits stay literal", entry: `db.a\xZZb`, namespace: `db.a\xZZb`, blocked: true},
		{name: "escaped backslash then x20 stays literal", entry: `db.a\\x20`, namespace: `db.a\x20`, blocked: true},
		{name: "escaped backslash then x20 is not a space", entry: `db.a\\x20`, namespace: "db.a ", blocked: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			black := NewNamespaceFilter(nil, []string{tt.entry})
			require.Equal(t, tt.blocked, black.FilterNs(tt.namespace), "blacklist")
			white := NewNamespaceFilter([]string{tt.entry}, nil)
			require.Equal(t, !tt.blocked, white.FilterNs(tt.namespace), "whitelist is the mirror")
		})
	}
}

// TestNamespaceFilterRejectsUndecodableEntry pins that an entry which decodes to
// invalid UTF-8 fails loudly at construction, naming the entry. \xE9 is a single
// byte and not a valid UTF-8 sequence; letting it through used to fail the whole
// list's compilation, which the blacklist silently ignored — disabling protection
// for every OTHER entry too.
func TestNamespaceFilterRejectsUndecodableEntry(t *testing.T) {
	require.Panics(t, func() {
		NewNamespaceFilter(nil, []string{`db.caf\xE9`, "db.secret"})
	}, "a blacklist entry decoding to invalid UTF-8 must fail at construction")

	require.Panics(t, func() {
		NewNamespaceFilter([]string{"db.good", `db.caf\xE9`}, nil)
	}, "the whitelist direction must fail too")

	require.Panics(t, func() {
		NewNamespaceFilter(nil, []string{"db.bad\xffname"})
	}, "invalid UTF-8 written directly in the config is rejected as well")

	// The correct multi-byte encoding must NOT be rejected.
	require.NotPanics(t, func() {
		b := NewNamespaceFilter(nil, []string{`db.caf\xC3\xA9`, "db.secret"})
		require.True(t, b.FilterNs("db.café"), "the two-byte encoding names café")
		require.True(t, b.FilterNs("db.secret"), "the unrelated entry keeps working")
		require.False(t, b.FilterNs("db.other"))
	})

	// Plain non-ASCII written directly is fine too.
	require.NotPanics(t, func() {
		b := NewNamespaceFilter(nil, []string{"db.café", "db.secret"})
		require.True(t, b.FilterNs("db.café"))
		require.True(t, b.FilterNs("db.secret"))
	})
}
