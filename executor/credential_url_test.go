package executor

import (
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"
)

// itCredentialURL builds a URI for an alternate account while preserving the
// original scheme (including mongodb+srv) and connection options, overriding
// credentials and authSource for authDB.
func itCredentialURL(rawURL, user, pass, authDB string) string {
	scheme := "mongodb://"
	rest := rawURL
	if idx := strings.Index(rawURL, "://"); idx >= 0 {
		scheme = rawURL[:idx+3]
		rest = rawURL[idx+3:]
	}
	authorityEnd := len(rest)
	for _, sep := range []string{"/", "?"} {
		if idx := strings.Index(rest, sep); idx >= 0 && idx < authorityEnd {
			authorityEnd = idx
		}
	}
	authority := rest[:authorityEnd]
	if at := strings.LastIndex(authority, "@"); at >= 0 {
		authority = authority[at+1:]
	}
	restAfter := rest[authorityEnd:]
	queryStr := ""
	if q := strings.Index(restAfter, "?"); q >= 0 {
		queryStr = restAfter[q+1:]
	}
	vals, err := url.ParseQuery(queryStr)
	if err != nil {
		vals = url.Values{}
	}
	// Driver option keys are case-insensitive and later duplicates win, while
	// url.Values.Encode sorts keys; remove any casing of authSource first.
	for key := range vals {
		if strings.EqualFold(key, "authSource") {
			vals.Del(key)
		}
	}
	vals.Set("authSource", authDB)
	return scheme + url.QueryEscape(user) + ":" + url.QueryEscape(pass) + "@" + authority +
		"/" + url.PathEscape(authDB) + "?" + vals.Encode()
}

func TestViewlessUnitItCredentialURL(t *testing.T) {
	raw := "mongodb://olduser:oldpass@h1:27017,h2:27017/admin?authSource=admin&retryWrites=true&replicaSet=rs1"
	u := itCredentialURL(raw, "new+user", "p+a:ss@word", "temp_db")
	assert.True(t, strings.HasPrefix(u, "mongodb://new%2Buser:p%2Ba%3Ass%40word@h1:27017,h2:27017/temp_db?"), u)
	assert.NotContains(t, u, "olduser")
	assert.NotContains(t, u, "oldpass")
	cs, err := connstring.ParseAndValidate(u)
	assert.NoError(t, err)
	assert.Equal(t, "new+user", cs.Username)
	assert.Equal(t, "p+a:ss@word", cs.Password)
	assert.Equal(t, "temp_db", cs.AuthSource)
	assert.Equal(t, "rs1", cs.ReplicaSet)
	assert.True(t, cs.RetryWrites)

	// Lowercase authsource from the input URI must not survive after override.
	lower := "mongodb://old:pass@h1:27017/admin?authsource=admin&retryWrites=true"
	u = itCredentialURL(lower, "u", "p", "temp_db")
	cs, err = connstring.ParseAndValidate(u)
	assert.NoError(t, err)
	assert.Equal(t, "temp_db", cs.AuthSource, "case-insensitive authSource duplicates must be removed: %s", u)

	srv := "mongodb+srv://old:pass@cluster.example.com/admin?authSource=admin&tls=true"
	u = itCredentialURL(srv, "u", "p", "temp_db")
	assert.True(t, strings.HasPrefix(u, "mongodb+srv://u:p@cluster.example.com/temp_db?"), u)
	vals, err := url.ParseQuery(strings.SplitN(u, "?", 2)[1])
	assert.NoError(t, err)
	assert.Equal(t, "temp_db", vals.Get("authSource"))
	assert.Equal(t, "true", vals.Get("tls"))
	assert.False(t, strings.Contains(u, "old"))
}
