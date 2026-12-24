package unit_test_common

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// RequireTestUrl returns the configured legacy/generic test target, or fails
// the test if neither MONGOSHAKE_TEST_URL nor MONGOSHAKE_TEST_URL_LEGACY is set.
func RequireTestUrl(t *testing.T) string {
	t.Helper()
	rawURL, ok := ConfiguredLegacyTestURL()
	rawURL = strings.TrimSpace(rawURL)
	if !ok || rawURL == "" {
		t.Fatalf("required environment %s or %s is not set", EnvTestUrl, EnvTestUrlLegacy)
	}
	return rawURL
}

// LegacyTestURL resolves the legacy integration target, preferring any
// process-provided URL (MONGOSHAKE_TEST_URL_LEGACY or MONGOSHAKE_TEST_URL) over
// values loaded from local files, then falling back to the legacy replica-set
// default.
func LegacyTestURL() string {
	return resolveLegacyTestURL()
}

var uniqueTestDBCounter uint64

func sanitizeTestDBPrefix(prefix string) string {
	if prefix == "" {
		return "ut"
	}
	var b strings.Builder
	for _, r := range prefix {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') ||
			r == '_' || r == '-' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "ut"
	}
	return b.String()
}

// UniqueTestDB returns a database name that cannot collide with another test
// run on the same server. Destructive fixtures must drop only names they
// created. Prefix characters outside [A-Za-z0-9_-] are replaced with '_'.
func UniqueTestDB(prefix string) string {
	prefix = sanitizeTestDBPrefix(prefix)
	seq := atomic.AddUint64(&uniqueTestDBCounter, 1)
	return prefix + "_" + strconv.Itoa(os.Getpid()) + "_" +
		strconv.FormatInt(time.Now().UnixNano(), 10) + "_" + strconv.FormatUint(seq, 10)
}

func parseFCVMajor(ver string) (int, error) {
	ver = strings.TrimSpace(ver)
	if ver == "" {
		return 0, errors.New("empty featureCompatibilityVersion")
	}
	parts := strings.Split(ver, ".")
	nums := make([]int, len(parts))
	for i, part := range parts {
		if part == "" {
			return 0, errors.New("invalid featureCompatibilityVersion")
		}
		n := 0
		for _, ch := range part {
			if ch < '0' || ch > '9' {
				return 0, errors.New("invalid featureCompatibilityVersion")
			}
			n = n*10 + int(ch-'0')
		}
		nums[i] = n
	}
	return nums[0], nil
}

// normalizeProbeMongoURI escapes raw userinfo the way the driver parses it.
// The second return value is false when the URI cannot be normalized safely
// (unsupported/uppercase scheme, missing separator, or an ambiguous '@' after a
// path/query delimiter); callers must not derive a diagnostic label from it.
func normalizeProbeMongoURI(raw string) (string, bool) {
	scheme, rest, ok := strings.Cut(raw, "://")
	if !ok || (scheme != "mongodb" && scheme != "mongodb+srv") {
		return raw, false
	}
	at := strings.LastIndex(rest, "@")
	if at < 0 {
		return raw, true
	}
	userInfo, after := rest[:at], rest[at+1:]
	if strings.ContainsAny(userInfo, "/?") {
		return raw, false
	}
	user, pass, hasPass := strings.Cut(userInfo, ":")
	decode := func(s string) string {
		if decoded, err := url.PathUnescape(s); err == nil {
			return decoded
		}
		return s
	}
	if !hasPass {
		if user == "" {
			return raw, false
		}
		return scheme + "://" + url.User(decode(user)).String() + "@" + after, true
	}
	return scheme + "://" + url.UserPassword(decode(user), decode(pass)).String() + "@" + after, true
}

func probeTargetLabel(raw string) string {
	normalized, ok := normalizeProbeMongoURI(raw)
	if !ok {
		return "<mongo-target>"
	}
	scheme, rest, ok := strings.Cut(normalized, "://")
	if !ok {
		return "<mongo-target>"
	}
	if end := strings.IndexAny(rest, "/?#"); end >= 0 {
		rest = rest[:end]
	}
	if at := strings.LastIndex(rest, "@"); at >= 0 {
		rest = rest[at+1:]
	}
	if rest == "" || len(rest) > 512 {
		return "<mongo-target>"
	}
	hosts := strings.Split(rest, ",")
	if scheme == "mongodb+srv" && len(hosts) > 1 {
		return "<mongo-target>"
	}
	for _, host := range hosts {
		if !isProbeHostLabel(host) {
			return "<mongo-target>"
		}
	}
	return rest
}

func isProbePort(port string) bool {
	if port == "" || len(port) > 5 {
		return false
	}
	n, err := strconv.Atoi(port)
	return err == nil && n > 0 && n <= 65535
}

func isProbeHostLabel(host string) bool {
	if host == "" {
		return false
	}
	if strings.HasPrefix(host, "[") {
		end := strings.Index(host, "]")
		if end <= 1 || net.ParseIP(host[1:end]) == nil {
			return false
		}
		rest := host[end+1:]
		return rest == "" || (strings.HasPrefix(rest, ":") && isProbePort(rest[1:]))
	}
	if strings.ContainsAny(host, "[]@/") || strings.Count(host, ":") > 1 {
		return false
	}
	hostName := host
	if idx := strings.LastIndex(host, ":"); idx >= 0 {
		hostName = host[:idx]
		if !isProbePort(host[idx+1:]) {
			return false
		}
	}
	if hostName == "" || len(hostName) > 253 {
		return false
	}
	for i := 0; i < len(hostName); i++ {
		c := hostName[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '.' || c == '-' || c == '_' {
			continue
		}
		return false
	}
	return true
}

func probeErrorSummary(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	var cmdErr mongo.CommandError
	if errors.As(err, &cmdErr) {
		return fmt.Sprintf("CommandError code=%d name=%s", cmdErr.Code, cmdErr.Name)
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return "network error"
	}
	return fmt.Sprintf("%T", err)
}

func probeTargetFCVMajor(rawURL string) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	normalized := rawURL
	if n, ok := normalizeProbeMongoURI(rawURL); ok {
		normalized = n
	}
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(normalized))
	if err != nil {
		return 0, err
	}
	defer func() { _ = client.Disconnect(context.Background()) }()
	res, err := client.Database("admin").RunCommand(ctx, bson.D{
		{Key: "getParameter", Value: 1},
		{Key: "featureCompatibilityVersion", Value: 1},
	}).DecodeBytes()
	if err != nil {
		return 0, err
	}
	fcv, ok := res.Lookup("featureCompatibilityVersion").DocumentOK()
	if !ok {
		return 0, errors.New("featureCompatibilityVersion is not a document")
	}
	verVal, err := fcv.LookupErr("version")
	if err != nil {
		return 0, err
	}
	ver, ok := verVal.StringValueOK()
	if !ok {
		return 0, errors.New("featureCompatibilityVersion.version is not a string")
	}
	return parseFCVMajor(ver)
}

// RequireTestUrl90 returns the 9.0 viewless URL injected via
// MONGOSHAKE_TEST_URL_90 and requires the target FCV >= 9.0.
func RequireTestUrl90(t *testing.T) string {
	t.Helper()
	rawURL := strings.TrimSpace(testEnvValue(EnvTestUrl90))
	if rawURL == "" {
		t.Fatalf("required environment %s is not set", EnvTestUrl90)
	}
	major, err := probeTargetFCVMajor(rawURL)
	if err != nil {
		t.Fatalf("failed to probe FCV of %s target[%s]: %s",
			EnvTestUrl90, probeTargetLabel(rawURL), probeErrorSummary(err))
	}
	if major < 9 {
		t.Fatalf("%s target FCV major=%d, expected viewless-capable FCV >= 9.0", EnvTestUrl90, major)
	}
	return rawURL
}

func probeTargetMongos(rawURL string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	normalized := rawURL
	if n, ok := normalizeProbeMongoURI(rawURL); ok {
		normalized = n
	}
	client, err := mongo.Connect(ctx, options.Client().ApplyURI(normalized))
	if err != nil {
		return false, err
	}
	defer func() { _ = client.Disconnect(context.Background()) }()
	res, err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).DecodeBytes()
	if err != nil {
		return false, err
	}
	if v, err := res.LookupErr("msg"); err == nil {
		if s, ok := v.StringValueOK(); ok && s == "isdbgrid" {
			return true, nil
		}
	}
	return false, nil
}

// RequireTestUrl90Sharding returns the 9.0 mongos target injected via
// MONGOSHAKE_TEST_URL_90_SHARDING. It verifies the endpoint is a mongos and,
// when getParameter is supported, that its FCV is >= 9.0.
func RequireTestUrl90Sharding(t *testing.T) string {
	t.Helper()
	rawURL := strings.TrimSpace(testEnvValue(EnvTestUrl90Sharding))
	if rawURL == "" {
		t.Fatalf("required environment %s is not set", EnvTestUrl90Sharding)
	}
	isMongos, err := probeTargetMongos(rawURL)
	if err != nil {
		t.Fatalf("failed to probe mongos of %s target[%s]: %s",
			EnvTestUrl90Sharding, probeTargetLabel(rawURL), probeErrorSummary(err))
	}
	if !isMongos {
		t.Fatalf("%s target is not a mongos (hello msg != isdbgrid)", EnvTestUrl90Sharding)
	}
	if major, fcvErr := probeTargetFCVMajor(rawURL); fcvErr == nil && major < 9 {
		t.Fatalf("%s target FCV major=%d, expected viewless-capable FCV >= 9.0", EnvTestUrl90Sharding, major)
	}
	return rawURL
}

// RequireTestUrl80Plus returns a MongoDB 8.0+ replica-set target for tests
// that need newer server behaviour (for example time-series bucket binary
// column diffs). It prefers a configured legacy/generic target that already
// runs FCV >= 8.0, otherwise it falls back to MONGOSHAKE_TEST_URL_90. The bool
// reports whether the target is viewless (FCV >= 9.0) so callers can assert
// the matching time-series oplog shape.
func RequireTestUrl80Plus(t *testing.T) (string, bool) {
	t.Helper()
	if raw, ok := ConfiguredLegacyTestURL(); ok && strings.TrimSpace(raw) != "" {
		major, err := probeTargetFCVMajor(raw)
		if err == nil && major >= 8 {
			return strings.TrimSpace(raw), major >= 9
		}
	}
	raw := strings.TrimSpace(testEnvValue(EnvTestUrl90))
	if raw == "" {
		t.Fatalf("no MongoDB 8.0+ target configured: set %s to a legacy 8.0+ target or %s to a 9.0 target",
			EnvTestUrl, EnvTestUrl90)
	}
	major, err := probeTargetFCVMajor(raw)
	if err != nil {
		t.Fatalf("failed to probe FCV of %s target[%s]: %s",
			EnvTestUrl90, probeTargetLabel(raw), probeErrorSummary(err))
	}
	if major < 8 {
		t.Fatalf("%s target FCV major=%d, expected MongoDB 8.0+", EnvTestUrl90, major)
	}
	return raw, major >= 9
}

// RequireTestUrlLegacy returns the configured legacy/generic target (same
// resolution rules as LegacyTestURL) and requires target FCV < 9.0. Missing
// configuration fails loudly; it never falls back to localhost.
func RequireTestUrlLegacy(t *testing.T) string {
	t.Helper()
	rawURL, ok := ConfiguredLegacyTestURL()
	rawURL = strings.TrimSpace(rawURL)
	if !ok || rawURL == "" {
		t.Fatalf("required environment %s or %s is not set", EnvTestUrlLegacy, EnvTestUrl)
	}
	major, err := probeTargetFCVMajor(rawURL)
	if err != nil {
		t.Fatalf("failed to probe FCV of legacy target[%s]: %s",
			probeTargetLabel(rawURL), probeErrorSummary(err))
	}
	if major >= 9 {
		t.Fatalf("legacy target FCV major=%d, expected legacy FCV < 9.0", major)
	}
	return rawURL
}
