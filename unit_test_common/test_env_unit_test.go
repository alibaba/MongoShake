package unit_test_common

import (
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"
)

func TestUnitTestEnvParser(t *testing.T) {
	data := "\ufeff" + `
# comment
MONGOSHAKE_TEST_URL_LEGACY=mongodb://user:pass@h1:1,h2:2/admin?replicaSet=rs
export MONGOSHAKE_TEST_USER="tester"
export	MONGOSHAKE_TEST_TAB="tabbed"
MONGOSHAKE_TEST_PASSWORD='p@ss=word'
exporture=ignored
OTHER_KEY=ignored
MONGOSHAKE_TEST_bad=ignored
MONGOSHAKE_TEST_INVALID-NAME=ignored
MONGOSHAKE_TEST_NO_VALUE
MONGOSHAKE_TEST_EMPTY=
MONGOSHAKE_TEST_QUOTED="a=b"
`
	got, err := parseTestEnvFile(data)
	require.NoError(t, err)
	assert.Equal(t, []testEnvKV{
		{key: EnvTestUrlLegacy, value: "mongodb://user:pass@h1:1,h2:2/admin?replicaSet=rs"},
		{key: EnvTestUser, value: "tester"},
		{key: "MONGOSHAKE_TEST_TAB", value: "tabbed"},
		{key: EnvTestPassword, value: "p@ss=word"},
		{key: "MONGOSHAKE_TEST_EMPTY", value: ""},
		{key: "MONGOSHAKE_TEST_QUOTED", value: "a=b"},
	}, got)

	_, err = parseTestEnvFile("MONGOSHAKE_TEST_LONG=" + strings.Repeat("x", 2*1024*1024))
	assert.Error(t, err, "oversized line must fail parsing instead of being silently truncated")
	_, err = parseTestEnvFile("MONGOSHAKE_TEST_BAD_QUOTE=\"unterminated\n")
	assert.Error(t, err, "unterminated quote must fail parsing instead of leaking the quote into the target")
}

func TestUnitTestEnvPriority(t *testing.T) {
	dir := t.TempDir()
	nested := filepath.Join(dir, "module", "executor")
	assert.NoError(t, os.MkdirAll(filepath.Join(dir, "module", "unit_test_common"), 0o755))
	assert.NoError(t, os.MkdirAll(nested, 0o755))
	repoFile := filepath.Join(dir, "module", "unit_test_common", "test_env.local")
	userFile := filepath.Join(dir, "user.env")
	assert.NoError(t, os.WriteFile(repoFile,
		[]byte("MONGOSHAKE_TEST_URL_LEGACY=repoLegacy\nMONGOSHAKE_TEST_URL_90=repo90\n"), 0o600))
	assert.NoError(t, os.WriteFile(userFile,
		[]byte("MONGOSHAKE_TEST_URL_LEGACY=userLegacy\nMONGOSHAKE_TEST_URL_90=user90\nMONGOSHAKE_TEST_PASSWORD=userpass\n"), 0o600))

	found, err := findRepoLocalTestEnvFrom(nested)
	assert.NoError(t, err)
	assert.Equal(t, repoFile, found)
	found, err = findRepoLocalTestEnvFrom(filepath.Join(dir, "nowhere"))
	assert.NoError(t, err)
	assert.Equal(t, "", found)

	layers, err := loadTestEnvLayers("", []string{repoFile, userFile})
	assert.NoError(t, err)
	assert.Len(t, layers, 2)
	assert.Equal(t, "repoLegacy", layers[0][EnvTestUrlLegacy])
	assert.Equal(t, "repo90", layers[0][EnvTestUrl90])
	assert.Equal(t, "userpass", layers[1][EnvTestPassword])

	process := func(k string) (string, bool) {
		if k == EnvTestUrl {
			return "mongodb://isolated", true
		}
		return "", false
	}
	u, ok := SelectConfiguredLegacyTestURL(process, layers)
	assert.True(t, ok)
	assert.Equal(t, "mongodb://isolated", u, "process generic URL must win over file legacy URL")

	emptyProcess := func(string) (string, bool) { return "", false }
	u, ok = SelectConfiguredLegacyTestURL(emptyProcess, layers)
	assert.True(t, ok)
	assert.Equal(t, "repoLegacy", u)

	// Higher file layer generic URL must win over lower file layer legacy URL.
	u, ok = SelectConfiguredLegacyTestURL(emptyProcess, []map[string]string{
		{EnvTestUrl: "mongodb://explicit-isolated"},
		{EnvTestUrlLegacy: "mongodb://repo-legacy"},
	})
	assert.True(t, ok)
	assert.Equal(t, "mongodb://explicit-isolated", u)

	// Process explicit empty value masks all lower layers so a local file
	// never becomes the target after the caller opted out.
	emptyLegacyProcess := func(k string) (string, bool) {
		if k == EnvTestUrlLegacy {
			return "", true
		}
		return "", false
	}
	_, ok = SelectConfiguredLegacyTestURL(emptyLegacyProcess, []map[string]string{
		{EnvTestUrlLegacy: "mongodb://repo-legacy"},
		{EnvTestUrl: "mongodb://repo-generic"},
	})
	assert.False(t, ok, "explicit empty process value must mask lower layers")

	emptyGenericProcess := func(k string) (string, bool) {
		if k == EnvTestUrl {
			return "", true
		}
		return "", false
	}
	_, ok = SelectConfiguredLegacyTestURL(emptyGenericProcess, []map[string]string{
		{EnvTestUrlLegacy: "mongodb://repo-legacy"},
	})
	assert.False(t, ok, "explicit empty generic value must mask lower legacy alias")

	// An explicit empty file layer also stops resolution before lower layers.
	_, ok = SelectConfiguredLegacyTestURL(emptyProcess, []map[string]string{
		{EnvTestUrl: ""},
		{EnvTestUrlLegacy: "mongodb://repo-legacy"},
	})
	assert.False(t, ok, "empty layer must mask lower layers")

	// 9.0-only configuration must not be treated as a legacy/generic target.
	nineOnlyProcess := func(k string) (string, bool) {
		if k == EnvTestUrl90 {
			return "mongodb://9.0-only", true
		}
		return "", false
	}
	u, ok = SelectConfiguredLegacyTestURL(nineOnlyProcess, []map[string]string{
		{EnvTestUrl90: "mongodb://file-9.0-only"},
	})
	assert.False(t, ok, "9.0-only config must not resolve a legacy target")
	assert.Empty(t, u)

	// Duplicate keys inside one file must keep the first occurrence.
	dupFile := filepath.Join(dir, "dup.env")
	assert.NoError(t, os.WriteFile(dupFile,
		[]byte("MONGOSHAKE_TEST_URL=first\nMONGOSHAKE_TEST_URL_LEGACY=firstLegacy\n"+
			"MONGOSHAKE_TEST_URL=second\nMONGOSHAKE_TEST_URL_LEGACY=secondLegacy\n"), 0o600))
	dupLayers, err := loadTestEnvLayers("", []string{dupFile})
	assert.NoError(t, err)
	assert.Len(t, dupLayers, 1)
	assert.Equal(t, "first", dupLayers[0][EnvTestUrl], "duplicate URL key must keep first value")
	assert.Equal(t, "firstLegacy", dupLayers[0][EnvTestUrlLegacy], "duplicate legacy key must keep first value")

	// Auto-discovered missing files may fall back; unreadable existing paths fail.
	unreadable := t.TempDir()
	_, err = loadTestEnvLayers("", []string{filepath.Join(dir, "missing.env"), unreadable})
	assert.Error(t, err)
	assert.NotContains(t, err.Error(), "repoLegacy")

	// Explicit MONGOSHAKE_TEST_ENV_FILE must exist/readable; invalid path aborts.
	_, err = loadTestEnvLayers(filepath.Join(dir, "missing-explicit.env"), nil)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "explicit test env file")
	assert.NotContains(t, err.Error(), "repoLegacy")

	explicitLayers, err := loadTestEnvLayers(repoFile, []string{userFile})
	assert.NoError(t, err)
	assert.Len(t, explicitLayers, 2)
	assert.Equal(t, "repoLegacy", explicitLayers[0][EnvTestUrlLegacy])

	// Discovery stops at module/repository boundaries.
	root := t.TempDir()
	assert.NoError(t, os.MkdirAll(filepath.Join(root, ".git"), 0o755))
	assert.NoError(t, os.MkdirAll(filepath.Join(root, "unit_test_common"), 0o755))
	assert.NoError(t, os.WriteFile(filepath.Join(root, "unit_test_common", "test_env.local"),
		[]byte("MONGOSHAKE_TEST_URL=outer\n"), 0o600))
	moduleRoot := filepath.Join(root, "module")
	assert.NoError(t, os.MkdirAll(filepath.Join(moduleRoot, "executor"), 0o755))
	assert.NoError(t, os.WriteFile(filepath.Join(moduleRoot, "go.mod"), []byte("module test\n"), 0o600))
	found, err = findRepoLocalTestEnvFrom(filepath.Join(moduleRoot, "executor"))
	assert.NoError(t, err)
	assert.Equal(t, "", found, "discovery must not escape module/repository boundary")
}

func TestUnitBuildTestURLUserInfo(t *testing.T) {
	const dummyEnv = "MONGOSHAKE_TEST_URL_UNIT_TEST_DUMMY"
	t.Setenv(dummyEnv, "")
	t.Setenv(EnvTestUser, "us er+@x")
	t.Setenv(EnvTestPassword, "p a+a:ss@word")

	u := buildTestURL(dummyEnv, "127.0.0.1:27017,127.0.0.1:27018", "zhongli-local")
	cs, err := connstring.ParseAndValidate(u)
	assert.NoError(t, err, "url=%s", u)
	assert.Equal(t, "us er+@x", cs.Username)
	assert.Equal(t, "p a+a:ss@word", cs.Password)
	assert.True(t, cs.UsernameSet)
	assert.True(t, cs.PasswordSet)
	assert.Equal(t, "zhongli-local", cs.ReplicaSet)
}

func TestSelectConfiguredLegacyTestURLTrims(t *testing.T) {
	process := func(k string) (string, bool) {
		if k == EnvTestUrlLegacy {
			return "  mongodb://trimmed  ", true
		}
		return "", false
	}
	u, ok := SelectConfiguredLegacyTestURL(process, nil)
	assert.True(t, ok)
	assert.Equal(t, "mongodb://trimmed", u)

	// Within the same layer the legacy alias wins over the generic alias.
	u, ok = SelectConfiguredLegacyTestURL(func(string) (string, bool) { return "", false },
		[]map[string]string{{
			EnvTestUrl:       "mongodb://generic",
			EnvTestUrlLegacy: "mongodb://legacy",
		}})
	assert.True(t, ok)
	assert.Equal(t, "mongodb://legacy", u)
}

func TestNormalizeProbeMongoURI(t *testing.T) {
	cases := []struct {
		raw         string
		user        string
		pass        string
		host        string
		passwordSet bool
	}{
		{
			raw:  "mongodb://user:p@ss@127.0.0.1:27030/admin?replicaSet=rs",
			user: "user", pass: "p@ss", host: "127.0.0.1:27030", passwordSet: true,
		},
		{
			raw:  "mongodb://user:p%40ss@127.0.0.1:27030/admin?replicaSet=rs",
			user: "user", pass: "p@ss", host: "127.0.0.1:27030", passwordSet: true,
		},
		{
			raw:  "mongodb://user:p#@ss@127.0.0.1:27030/admin",
			user: "user", pass: "p#@ss", host: "127.0.0.1:27030", passwordSet: true,
		},
		{
			raw:  "mongodb+srv://user:p@ss@cluster.example.com/admin",
			user: "user", pass: "p@ss", host: "cluster.example.com", passwordSet: true,
		},
		{
			raw:  "mongodb://user@127.0.0.1:27030/admin",
			user: "user", host: "127.0.0.1:27030", passwordSet: false,
		},
	}
	for _, tc := range cases {
		normalized, ok := normalizeProbeMongoURI(tc.raw)
		require.True(t, ok, "raw=%s", tc.raw)
		if strings.HasPrefix(tc.raw, "mongodb+srv://") {
			// ParseAndValidate performs DNS SRV lookups for mongodb+srv, so
			// verify the escaped userinfo and host directly.
			u, err := url.Parse(normalized)
			require.NoError(t, err, "normalized=%s", normalized)
			assert.Equal(t, tc.user, u.User.Username(), "raw=%s", tc.raw)
			pass, passwordSet := u.User.Password()
			assert.Equal(t, tc.pass, pass, "raw=%s", tc.raw)
			assert.Equal(t, tc.passwordSet, passwordSet, "raw=%s", tc.raw)
			assert.Equal(t, tc.host, u.Host, "raw=%s", tc.raw)
			continue
		}
		cs, err := connstring.ParseAndValidate(normalized)
		require.NoError(t, err, "normalized=%s", normalized)
		assert.Equal(t, tc.user, cs.Username, "raw=%s", tc.raw)
		assert.Equal(t, tc.pass, cs.Password, "raw=%s", tc.raw)
		assert.Equal(t, tc.passwordSet, cs.PasswordSet, "raw=%s", tc.raw)
		assert.Equal(t, tc.host, cs.Hosts[0], "raw=%s", tc.raw)
	}
	invalid := []string{
		"MONGODB://user:pass@host:27017/admin",
		"http://user:pass@host:27017/admin",
		"mongodb://127.0.0.1:27017/admin?x=secret@host",
		"mongodb://user:pass@127.0.0.1:27017/db/a@host",
	}
	for _, raw := range invalid {
		_, ok := normalizeProbeMongoURI(raw)
		assert.False(t, ok, "raw=%s", raw)
		assert.Equal(t, "<mongo-target>", probeTargetLabel(raw), "raw=%s", raw)
	}
	assert.Equal(t, "127.0.0.1:27030",
		probeTargetLabel("mongodb://fakeuser:fakepass@127.0.0.1:27030/admin?authSource=admin"))
	assert.Equal(t, "cluster.example.com",
		probeTargetLabel("mongodb+srv://fakeuser:p#secret@cluster.example.com/admin"))
	assert.Equal(t, "[::1]:27030", probeTargetLabel("mongodb://[::1]:27030/admin"))
	for _, raw := range []string{
		"mongodb://fakeuser:fakepass@bad uri",
		"mongodb://fakeuser:fakepass",
		"mongodb://host:notaport",
		"mongodb://host:70000",
		"mongodb+srv://host1:27017,host2:27017/admin",
	} {
		assert.Equal(t, "<mongo-target>", probeTargetLabel(raw), "raw=%s", raw)
	}
}

func TestUnitLegacyTestURLProcessWins(t *testing.T) {
	t.Setenv(EnvTestUrlLegacy, "")
	t.Setenv(EnvTestUrl, "mongodb://process-isolated")
	assert.Equal(t, "mongodb://process-isolated", LegacyTestURL(),
		"process generic URL must win over file-provided legacy URL")
}

func TestParseFCVMajor(t *testing.T) {
	cases := []struct {
		input string
		major int
		fail  bool
	}{
		{input: "7.0", major: 7},
		{input: "8.0", major: 8},
		{input: "9.0", major: 9},
		{input: " 10.0 ", major: 10},
		{input: "9", major: 9},
		{input: "", fail: true},
		{input: "abc", fail: true},
		{input: ".1", fail: true},
		{input: "-1.0", fail: true},
		{input: "9.x", fail: true},
	}
	for _, c := range cases {
		major, err := parseFCVMajor(c.input)
		if c.fail {
			assert.Error(t, err, "input=%q", c.input)
			continue
		}
		assert.NoError(t, err, "input=%q", c.input)
		assert.Equal(t, c.major, major, "input=%q", c.input)
	}
}

func TestUniqueTestDB(t *testing.T) {
	a := UniqueTestDB("ut_probe")
	b := UniqueTestDB("ut_probe")
	assert.True(t, strings.HasPrefix(a, "ut_probe_"))
	assert.NotEqual(t, a, b)
	for _, invalid := range []string{".", "/", "\\", " ", "$", "\x00"} {
		assert.NotContains(t, a, invalid)
	}
	bad := UniqueTestDB("bad/name.$ \x00")
	assert.True(t, strings.HasPrefix(bad, "bad_name_"), "bad=%s", bad)
	for _, r := range bad {
		assert.True(t, (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') ||
			(r >= '0' && r <= '9') || r == '_' || r == '-', "unexpected char %q in %s", r, bad)
	}
	assert.True(t, strings.HasPrefix(UniqueTestDB(""), "ut_"))
	assert.True(t, strings.HasPrefix(UniqueTestDB("$$$"), "___"))
}
