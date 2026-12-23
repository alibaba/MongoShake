package unit_test_common

import (
	"net/url"
	"os"
	"strings"
)

// Test endpoints (hosts only). Credentials must never be committed: inject full
// URLs via MONGOSHAKE_TEST_URL* environment variables, or inject
// MONGOSHAKE_TEST_USER / MONGOSHAKE_TEST_PASSWORD to be combined with the
// non-secret default hosts below.
// Local values may also be placed in MONGOSHAKE_TEST_ENV_FILE,
// unit_test_common/test_env.local (gitignored, found by walking up from cwd) or
// ~/.config/mongoshake/test.env; see test_env.example for format and priority
// (process env > explicit file > repo-local file > user file).
const (
	EnvTestUrl                 = "MONGOSHAKE_TEST_URL"
	EnvTestUrlLegacy           = "MONGOSHAKE_TEST_URL_LEGACY"
	EnvTestUrl90               = "MONGOSHAKE_TEST_URL_90"
	EnvTestUrl90Sharding       = "MONGOSHAKE_TEST_URL_90_SHARDING"
	EnvTestUrlConfigServer     = "MONGOSHAKE_TEST_URL_CONFIG_SERVER"
	EnvTestUrlSharding         = "MONGOSHAKE_TEST_URL_SHARDING"
	EnvTestUrlServerlessTenant = "MONGOSHAKE_TEST_URL_SERVERLESS"
	EnvTestUrlSsl              = "MONGOSHAKE_TEST_URL_SSL"
	EnvTestCaPem               = "MONGOSHAKE_TEST_CA_PEM"
	EnvTestUser                = "MONGOSHAKE_TEST_USER"
	EnvTestPassword            = "MONGOSHAKE_TEST_PASSWORD"

	defaultLegacyHosts = "localhost:27017"
)

func buildTestURL(envFull, defaultHosts, replicaSet string) string {
	if full := strings.TrimSpace(testEnvValue(envFull)); full != "" {
		return full
	}
	if defaultHosts == "" {
		return ""
	}
	user := strings.TrimSpace(testEnvValue(EnvTestUser))
	pass, _ := testEnvLookup(EnvTestPassword)
	auth := ""
	if user != "" {
		// mongo-driver v1 decodes userinfo with url.PathUnescape, so escape
		// through net/url's userinfo rules: '+' stays literal and spaces become
		// %20. url.QueryEscape would turn a space into '+' and corrupt it.
		if pass != "" {
			auth = url.UserPassword(user, pass).String() + "@"
		} else {
			auth = url.User(user).String() + "@"
		}
	}
	u := "mongodb://" + auth + defaultHosts + "/admin"
	if replicaSet != "" {
		u += "?replicaSet=" + url.QueryEscape(replicaSet)
	}
	return u
}

func resolveLegacyTestURL() string {
	if u, ok := ConfiguredLegacyTestURL(); ok {
		return u
	}
	return buildTestURL("", defaultLegacyHosts, "")
}

// ConfiguredLegacyTestURL returns a legacy/generic URL only when one was
// explicitly provided by process env or local config files.
func ConfiguredLegacyTestURL() (string, bool) {
	ensureTestEnvLoaded()
	return SelectConfiguredLegacyTestURL(os.LookupEnv, testEnvFileLayers)
}

// SelectConfiguredLegacyTestURL resolves MONGOSHAKE_TEST_URL_LEGACY /
// MONGOSHAKE_TEST_URL layer by layer (process env, then each file layer). Within
// a layer the legacy key wins over generic; a non-empty value in a higher layer
// beats lower layers even if the other alias appears there. An explicit empty
// value at a layer with no non-empty alias masks all lower layers so a local
// file can never silently become the target once the caller opted out.
func SelectConfiguredLegacyTestURL(processLookup func(string) (string, bool),
	fileLayers []map[string]string) (string, bool) {
	selectFrom := func(legacyVal string, legacySet bool, genericVal string, genericSet bool) (string, bool, bool) {
		if legacySet && strings.TrimSpace(legacyVal) != "" {
			return strings.TrimSpace(legacyVal), true, true
		}
		if genericSet && strings.TrimSpace(genericVal) != "" {
			return strings.TrimSpace(genericVal), true, true
		}
		return "", false, legacySet || genericSet
	}
	legacyVal, legacySet := processLookup(EnvTestUrlLegacy)
	genericVal, genericSet := processLookup(EnvTestUrl)
	if u, ok, stop := selectFrom(legacyVal, legacySet, genericVal, genericSet); ok || stop {
		return u, ok
	}
	for _, layer := range fileLayers {
		legacyVal, legacySet := layer[EnvTestUrlLegacy]
		genericVal, genericSet := layer[EnvTestUrl]
		if u, ok, stop := selectFrom(legacyVal, legacySet, genericVal, genericSet); ok || stop {
			return u, ok
		}
	}
	return "", false
}

var (
	// Legacy/general targets: full URL env override or hosts +
	// MONGOSHAKE_TEST_USER/PASSWORD.
	TestUrl = resolveLegacyTestURL()
	// 9.0 viewless replica set URL, injected via MONGOSHAKE_TEST_URL_90.
	TestUrl90Viewless = strings.TrimSpace(testEnvValue(EnvTestUrl90))
	// 9.0 sharded cluster (mongos) URL, injected via MONGOSHAKE_TEST_URL_90_SHARDING.
	TestUrl90Sharding = strings.TrimSpace(testEnvValue(EnvTestUrl90Sharding))

	TestUrlConfigServer     = buildTestURL(EnvTestUrlConfigServer, "", "")
	TestUrlServerlessTenant = buildTestURL(EnvTestUrlServerlessTenant, "", "")
	TestUrlSharding         = buildTestURL(EnvTestUrlSharding, "", "")
	TestUrlSsl              = buildTestURL(EnvTestUrlSsl, "", "")
	TestCaPem               = testEnvValue(EnvTestCaPem)
)
