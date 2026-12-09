package filter

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNamespaceFilterRuleMatching(t *testing.T) {
	tests := []struct {
		name      string
		white     []string
		black     []string
		namespace string
		filtered  bool
	}{
		{name: "no rules", namespace: "source.items"},
		{name: "white exact match", white: []string{"source.items"}, namespace: "source.items"},
		{name: "white database prefix", white: []string{"source"}, namespace: "source.items"},
		{name: "white collection prefix", white: []string{"source.items"}, namespace: "source.items.archive"},
		{name: "white prefix boundary", white: []string{"source.items"}, namespace: "source.items2", filtered: true},
		{name: "white literal dot", white: []string{"source.items"}, namespace: "sourceXitems", filtered: true},

		// Entries are literal namespaces, not patterns (#1076). A character class
		// in the configuration names a collection that literally contains brackets.
		{name: "white bracket name exact", white: []string{"source.events[0-9]"}, namespace: "source.events[0-9]"},
		{name: "white bracket name prefix", white: []string{"source.events[0-9]"}, namespace: "source.events[0-9].archive"},
		{name: "white bracket name boundary", white: []string{"source.events[0-9]"}, namespace: "source.events[0-9]X", filtered: true},
		{name: "white bracket name is not a class", white: []string{"source.events[0-9]"}, namespace: "source.events7", filtered: true},
		{name: "white bracket name miss", white: []string{"source.events[0-9]"}, namespace: "source.eventsX", filtered: true},
		{name: "black exact match", black: []string{"source.items"}, namespace: "source.items", filtered: true},
		{name: "black database prefix", black: []string{"source"}, namespace: "source.items", filtered: true},
		{name: "black bracket name exact", black: []string{"source.events[0-9]"}, namespace: "source.events[0-9]", filtered: true},
		{name: "black bracket name prefix", black: []string{"source.events[0-9]"}, namespace: "source.events[0-9].archive", filtered: true},
		{name: "black bracket name is not a class", black: []string{"source.events[0-9]"}, namespace: "source.events7.archive"},
		{name: "black bracket name miss", black: []string{"source.events[0-9]"}, namespace: "source.eventsX"},
		{name: "black overrides white", white: []string{"source"}, black: []string{"source.items"}, namespace: "source.items", filtered: true},

		// An unclosed bracket used to be an invalid regex that disabled the whole
		// list; it is now an ordinary literal name.
		{name: "white unclosed bracket exact", white: []string{"source.["}, namespace: "source.["},
		{name: "white unclosed bracket rejects others", white: []string{"source.["}, namespace: "source.items", filtered: true},
		{name: "black unclosed bracket exact", black: []string{"source.["}, namespace: "source.[", filtered: true},
		{name: "black unclosed bracket allows others", black: []string{"source.["}, namespace: "source.items"},
		{name: "black literal bracket with valid white", white: []string{"source"}, black: []string{"source.["}, namespace: "source.items"},
		{name: "white unclosed bracket command exception", white: []string{"source.["}, namespace: "source.$cmd"},
		{name: "white command exception", white: []string{"source.items"}, namespace: "source.$cmd"},
		{name: "system views exception", white: []string{"source.items"}, namespace: "other.system.views"},

		{name: "bucket bracket name exact", white: []string{"source.events[0-9]"}, namespace: "source.system.buckets.events[0-9]"},
		{name: "bucket bracket name is not a class", white: []string{"source.events[0-9]"}, namespace: "source.system.buckets.events7", filtered: true},
		{name: "bucket logical name miss", white: []string{"source.events[0-9]"}, namespace: "source.system.buckets.eventsX", filtered: true},
		{name: "bucket blacklist bracket exact", black: []string{"source.events[0-9]"}, namespace: "source.system.buckets.events[0-9]", filtered: true},
		{name: "bucket blacklist bracket is not a class", black: []string{"source.events[0-9]"}, namespace: "source.system.buckets.events7"},

		// Multi-entry lists: the alternation grouping must hold (#1074 review gap).
		{name: "multi white first exact", white: []string{"source.items", "source.orders"}, namespace: "source.items"},
		{name: "multi white second exact", white: []string{"source.items", "source.orders"}, namespace: "source.orders"},
		{name: "multi white second prefix", white: []string{"source.items", "source.orders"}, namespace: "source.orders.archive"},
		{name: "multi white first boundary", white: []string{"source.items", "source.orders"}, namespace: "source.items2", filtered: true},
		{name: "multi white second boundary", white: []string{"source.items", "source.orders"}, namespace: "source.orders2", filtered: true},
		{name: "multi white outsider", white: []string{"source.items", "source.orders"}, namespace: "source.unknown", filtered: true},
		{name: "multi black second exact", black: []string{"source.items", "source.orders"}, namespace: "source.orders", filtered: true},
		{name: "multi black first boundary", black: []string{"source.items", "source.orders"}, namespace: "source.items2"},
		{name: "multi black second boundary", black: []string{"source.items", "source.orders"}, namespace: "source.orders2"},
		{name: "multi mixed db and collection", white: []string{"whole", "other.coll"}, namespace: "whole.anything"},
		{name: "multi mixed boundary", white: []string{"whole", "other.coll"}, namespace: "other.coll2", filtered: true},
		{name: "three entries middle", white: []string{"a.one", "b.two", "c.three"}, namespace: "b.two"},
		{name: "three entries boundary", white: []string{"a.one", "b.two", "c.three"}, namespace: "b.two2", filtered: true},
		{name: "near miss prefixes short", white: []string{"p.q", "p.qr"}, namespace: "p.q"},
		{name: "near miss prefixes long", white: []string{"p.q", "p.qr"}, namespace: "p.qr"},
		{name: "near miss prefixes outsider", white: []string{"p.q", "p.qr"}, namespace: "p.qs", filtered: true},
		{name: "duplicate entries", white: []string{"dup.a", "dup.a"}, namespace: "dup.a"},
		{name: "duplicate entries boundary", white: []string{"dup.a", "dup.a"}, namespace: "dup.a2", filtered: true},
		{name: "one malformed entry keeps the others", white: []string{"source.items", "source.logs[2026"}, namespace: "source.items"},
		{name: "one malformed entry black keeps the others", black: []string{"source.items", "source.logs[2026"}, namespace: "source.items", filtered: true},

		// Other metacharacters MongoDB permits in collection names.
		{name: "pipe name exact", white: []string{"source.a|b"}, namespace: "source.a|b"},
		{name: "pipe name does not widen", white: []string{"source.a|b"}, namespace: "source.aSECRET", filtered: true},
		{name: "pipe name does not cross databases", white: []string{"source.a|b"}, namespace: "b.c", filtered: true},
		{name: "plus name exact", white: []string{"source.a+b"}, namespace: "source.a+b"},
		{name: "star name exact", white: []string{"source.star*"}, namespace: "source.star*"},
		{name: "question name exact", white: []string{"source.q?"}, namespace: "source.q?"},
		{name: "brace name exact", white: []string{"source.a{2}"}, namespace: "source.a{2}"},
		{name: "caret name exact", white: []string{"source.caret^x"}, namespace: "source.caret^x"},
		{name: "dollar name exact", white: []string{"source.a$b"}, namespace: "source.a$b"}, // synthetic: MongoDB rejects "$" in collection names
		{name: "paren name exact", white: []string{"source.coll(1)"}, namespace: "source.coll(1)"},
		{name: "backslash name exact", white: []string{"source.back\\slash"}, namespace: "source.back\\slash"},
		{name: "metachar database prefix", white: []string{"my[db"}, namespace: "my[db.coll"},
		{name: "metachar database boundary", white: []string{"my[db"}, namespace: "my[dbX.coll", filtered: true},

		// Degenerate entries.
		{name: "empty entry matches empty namespace", white: []string{""}, namespace: ""},
		{name: "empty entry rejects normal namespace", white: []string{""}, namespace: "source.items", filtered: true},
		{name: "trailing dot entry exact", white: []string{"source."}, namespace: "source."},
		{name: "trailing dot entry rejects sibling", white: []string{"source."}, namespace: "source.items", filtered: true},
		{name: "unicode name exact", white: []string{"中文.表"}, namespace: "中文.表"},
		{name: "unicode name boundary", white: []string{"中文.表"}, namespace: "中文.表X", filtered: true},

		// The prefix arm must stay anchored: an entry is never a suffix match.
		{name: "white suffix position rejected", white: []string{"app.orders"}, namespace: "myapp.orders.archive", filtered: true},
		{name: "white mid namespace rejected", white: []string{"app.orders"}, namespace: "other.app.orders", filtered: true},
		{name: "black suffix position allowed", black: []string{"app.orders"}, namespace: "myapp.orders.archive"},
		{name: "black mid namespace allowed", black: []string{"app.orders"}, namespace: "other.app.orders"},
		{name: "multi entry suffix position rejected", white: []string{"x.one", "app.orders"}, namespace: "myapp.orders.archive", filtered: true},
		{name: "quoted entry suffix position rejected", white: []string{"app.a+b"}, namespace: "xapp.a+b", filtered: true},

		// Non-ASCII names are ordinary literals; the multi-byte hex escape names the
		// same collection. An entry decoding to invalid UTF-8 is rejected at
		// construction, covered by TestNamespaceFilterRejectsUndecodableEntry.
		{name: "unicode name via hex bytes", black: []string{`db.caf\xC3\xA9`}, namespace: "db.café", filtered: true},
		{name: "unicode hex does not hit a sibling", black: []string{`db.caf\xC3\xA9`}, namespace: "db.cafe"},
		{name: "unicode entry keeps its neighbours", black: []string{`db.caf\xC3\xA9`, "db.secret"}, namespace: "db.secret", filtered: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := NewNamespaceFilter(tt.white, tt.black)
			require.Equal(t, tt.filtered, f.FilterNs(tt.namespace))
		})
	}
}

func BenchmarkNamespaceFilterNs(b *testing.B) {
	for _, size := range []int{1, 4, 23} {
		rules := make([]string, size)
		for i := range rules {
			rules[i] = fmt.Sprintf("source.collection%02d", i)
		}
		tests := []struct {
			name      string
			white     []string
			black     []string
			namespace string
			filtered  bool
		}{
			{name: "white_match", white: rules, namespace: rules[size-1]},
			{name: "white_miss", white: rules, namespace: "other.collection", filtered: true},
			{name: "black_match", black: rules, namespace: rules[size-1], filtered: true},
			{name: "black_miss", black: rules, namespace: "other.collection"},
		}
		for _, tt := range tests {
			b.Run(fmt.Sprintf("%s/%d", tt.name, size), func(b *testing.B) {
				f := NewNamespaceFilter(tt.white, tt.black)
				if f.FilterNs(tt.namespace) != tt.filtered {
					b.Fatal("unexpected filtering result")
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					f.FilterNs(tt.namespace)
				}
			})
		}
	}
}
