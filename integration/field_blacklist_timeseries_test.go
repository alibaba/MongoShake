//go:build integration

// Guards review #1066 round-3 P1: field-level projection on a time-series collection
// must be rejected at startup (before any target drop/create), because the required
// timeField cannot be projected out. Runs the real collector and asserts it exits with
// the timeseries rejection (sanitize errors go to stdout, so capture it).
//
// Run: go test -tags integration ./integration -run TestFieldBlacklistTimeseriesRejected -v -timeout 3m
package integration

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/bson"
)

func TestFieldBlacklistTimeseriesRejected(t *testing.T) {
	srcURL := ffEnvOr("MSHAKE_CS_SRC_URL", "mongodb://127.0.0.1:27030")
	src := ffDial(t, srcURL)
	ctx := context.Background()

	const db, coll = "fb_ts_it", "c1"
	_ = src.Database(db).RunCommand(ctx, bson.D{{Key: "drop", Value: coll}}).Err()
	// fixture self-check: create a genuine time-series collection with timeField "when"
	if err := src.Database(db).RunCommand(ctx, bson.D{
		{Key: "create", Value: coll},
		{Key: "timeseries", Value: bson.D{
			{Key: "timeField", Value: "when"},
			{Key: "metaField", Value: "meta"},
			{Key: "granularity", Value: "seconds"},
		}},
	}).Err(); err != nil {
		t.Skipf("cannot create timeseries collection (source may not support it): %v", err)
	}
	defer func() { _ = src.Database(db).RunCommand(ctx, bson.D{{Key: "drop", Value: coll}}).Err() }()

	// confirm the fixture really is timeseries
	specs, err := src.Database(db).ListCollectionSpecifications(ctx, bson.D{{Key: "name", Value: coll}})
	if err != nil || len(specs) == 0 {
		t.Fatalf("list collections: %v", err)
	}
	if _, ok := specs[0].Options.Lookup("timeseries").DocumentOK(); !ok {
		t.Fatalf("fixture is not a timeseries collection")
	}

	logDir := t.TempDir()
	tpl, err := os.ReadFile(filepath.Join(ffRepoRoot(t), "conf", "collector.conf"))
	if err != nil {
		t.Fatalf("read conf: %v", err)
	}
	confStr := string(tpl)
	set := func(key, value string) {
		re := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(key) + `\s*=.*$`)
		if !re.MatchString(confStr) {
			confStr += "\n" + key + " = " + value + "\n"
			return
		}
		confStr = re.ReplaceAllString(confStr, key+" = "+value)
	}
	set("id", "fb_ts_it")
	set("sync_mode", "incr")
	set("mongo_urls", srcURL)
	set("mongo_connect_mode", "standalone")
	set("tunnel", "direct")
	set("tunnel.address", ffEnvOr("MSHAKE_TGT_URL", "mongodb://127.0.0.1:27019"))
	set("incr_sync.mongo_fetch_method", "change_stream")
	set("filter.namespace.white", db+"."+coll)
	set("incr_sync.field.blacklist", db+"."+coll+":when")
	set("checkpoint.storage.collection", "ckpt_fb_ts")
	set("checkpoint.storage.url", srcURL)
	set("full_sync.http_port", "19371")
	set("incr_sync.http_port", "19370")
	set("prom.http_port", "19372")
	set("system_profile_port", "19470")
	set("log.dir", logDir)
	set("log.file", "collector-fbts.log")
	set("tunnel.kafka.producer.max_message_bytes", "18874368")
	confPath := filepath.Join(logDir, "collector-fbts.conf")
	if err := os.WriteFile(confPath, []byte(confStr), 0o644); err != nil {
		t.Fatalf("write conf: %v", err)
	}

	cmd := exec.Command("go", "run", "./cmd/collector", "-conf="+confPath)
	cmd.Dir = ffRepoRoot(t)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	_ = cmd.Start()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-done:
		// expected: collector exits because sanitize rejects the timeseries projection
	case <-time.After(90 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatalf("collector did not exit; timeseries projection was not rejected. output:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "time-series collection") {
		t.Fatalf("expected timeseries rejection, got:\n%s", out.String())
	}
}