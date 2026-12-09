package filter

import (
	"os"
	"path/filepath"
	"testing"

	nimo "github.com/gugemichael/nimo4go"
	"github.com/stretchr/testify/require"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
)

// loadNamespaceBlack runs the real collector.conf loader rather than handing a
// string slice to the filter, so the loader's own constraints are part of the
// regression: it reads line by line, does not process escapes, and splits @@
// lists on lines.
func loadNamespaceBlack(t *testing.T, dir, body string) []string {
	t.Helper()
	path := filepath.Join(dir, "collector.conf")
	require.NoError(t, os.WriteFile(path, []byte(body), 0644))
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	var options conf.Configuration
	require.NoError(t, nimo.NewConfigLoader(f).Load(&options))
	return options.FilterNamespaceBlack
}

func TestNamespaceFilterNewlineThroughConfigLoader(t *testing.T) {
	dir := t.TempDir()

	// A real newline inside the value is not expressible: the loader treats the
	// remainder as a new key line and fails.
	broken := filepath.Join(dir, "broken.conf")
	require.NoError(t, os.WriteFile(broken, []byte("filter.namespace.black = db.foo\nbar\n"), 0644))
	f, err := os.Open(broken)
	require.NoError(t, err)
	var opts conf.Configuration
	loadErr := nimo.NewConfigLoader(f).Load(&opts)
	f.Close()
	require.Error(t, loadErr, "a literal newline in a value must fail to parse")

	// An @@ list splits on lines, so it cannot carry the name either.
	listDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(listDir, "list.txt"), []byte("db.foo\nbar\n"), 0644))
	atEntries := loadNamespaceBlack(t, listDir, "filter.namespace.black = @@list.txt\n")
	require.Equal(t, []string{"db.foo", "bar"}, atEntries, "@@ lists split on lines")

	// The escape form is the only expressible one, and it must still name the
	// real-newline collection after entries are treated literally.
	entries := loadNamespaceBlack(t, t.TempDir(), "filter.namespace.black = db.foo\\nbar\n")
	require.Equal(t, []string{`db.foo\nbar`}, entries, "the loader does not process escapes")

	black := NewNamespaceFilter(nil, entries)
	require.True(t, black.FilterNs("db.foo\nbar"), "the configured escape must exclude the real-newline collection")
	require.True(t, black.FilterNs("db.foo\nbar.sub"), "and its children")
	require.False(t, black.FilterNs("db.plain"), "without excluding everything else")
}

// TestNamespaceFilterTrailingSpaceThroughConfigLoader is the regression the
// escape exists for: the loader trims spaces from both ends of a value and from
// every @@ line, so writing the trailing space literally selects a DIFFERENT
// collection. Both collections must be distinguishable through the real loader.
func TestNamespaceFilterTrailingSpaceThroughConfigLoader(t *testing.T) {
	// Writing the space literally loses it, and then the wrong collection is hit.
	trimmed := loadNamespaceBlack(t, t.TempDir(), "filter.namespace.black = db.plain \n")
	require.Equal(t, []string{"db.plain"}, trimmed, "the loader trims the trailing space")
	wrong := NewNamespaceFilter(nil, trimmed)
	require.True(t, wrong.FilterNs("db.plain"), "the plain name is excluded instead")
	require.False(t, wrong.FilterNs("db.plain "), "the intended collection is not excluded")

	// An @@ list is trimmed the same way.
	listDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(listDir, "list.txt"), []byte("db.plain \n"), 0644))
	require.Equal(t, []string{"db.plain"}, loadNamespaceBlack(t, listDir, "filter.namespace.black = @@list.txt\n"))

	// The hex escape survives the loader and selects exactly the intended name.
	entries := loadNamespaceBlack(t, t.TempDir(), "filter.namespace.black = db.plain\\x20\n")
	require.Equal(t, []string{`db.plain\x20`}, entries)
	black := NewNamespaceFilter(nil, entries)
	require.True(t, black.FilterNs("db.plain "), "the trailing-space collection is excluded")
	require.False(t, black.FilterNs("db.plain"), "the plain collection is not")
}

// TestNamespaceFilterUndecodableEntryThroughConfigLoader is the two-entry config
// from the review, driven through the real loader in both forms. The failure must
// be loud: silently ignoring the blacklist compile error left db.secret unprotected.
func TestNamespaceFilterUndecodableEntryThroughConfigLoader(t *testing.T) {
	const conf = "filter.namespace.black = db.caf\\xE9;db.secret\n"

	entries := loadNamespaceBlack(t, t.TempDir(), conf)
	require.Equal(t, []string{`db.caf\xE9`, "db.secret"}, entries)
	require.Panics(t, func() { NewNamespaceFilter(nil, entries) },
		"the inline form must fail at construction, not disable the whole blacklist")

	listDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(listDir, "list.txt"), []byte("db.caf\\xE9\ndb.secret\n"), 0644))
	atEntries := loadNamespaceBlack(t, listDir, "filter.namespace.black = @@list.txt\n")
	require.Equal(t, []string{`db.caf\xE9`, "db.secret"}, atEntries)
	require.Panics(t, func() { NewNamespaceFilter(nil, atEntries) }, "the @@ form must fail too")

	// The correct encoding loads and protects BOTH entries.
	good := loadNamespaceBlack(t, t.TempDir(), "filter.namespace.black = db.caf\\xC3\\xA9;db.secret\n")
	black := NewNamespaceFilter(nil, good)
	require.True(t, black.FilterNs("db.café"))
	require.True(t, black.FilterNs("db.secret"))
	require.False(t, black.FilterNs("db.other"))
}
