//go:build integration

// Guards review #1066 round-5 P1: the timeseries precheck must scan the same source
// scope full sync reads -- mongos when mongo_s_url is set, otherwise EVERY shard in
// mongo_urls. An unsharded collection lives only on its database's primary shard, so
// checking mongo_urls[0] alone lets a time-series collection on another shard through;
// full sync then drops/recreates the target and only the first write fails.
//
// The fixture pins the database to shard2 and asserts the collection is invisible on
// shard1, so the "shard1;shard2" ordering really does exercise the miss. A sentinel
// document pre-seeded on the target proves the rejection happened BEFORE any drop:
// asserting only the exit message would also pass for a run that destroyed the target
// first and failed later.
//
// Run: go test -tags integration ./integration -run TestFieldBlacklistTimeseriesShardScope -v -timeout 8m
package integration

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func fbTsShardHasColl(t *testing.T, client *mongo.Client, db, coll string) bool {
	t.Helper()
	specs, err := client.Database(db).ListCollectionSpecifications(context.Background(),
		bson.D{{Key: "name", Value: coll}})
	if err != nil {
		t.Fatalf("list collections on %s: %v", db, err)
	}
	return len(specs) > 0
}

func TestFieldBlacklistTimeseriesShardScope(t *testing.T) {
	mongosURL := ffEnvOr("MSHAKE_MONGOS_URL", "mongodb://127.0.0.1:27018")
	shard1URL := ffEnvOr("MSHAKE_SHARD1_URL", "mongodb://127.0.0.1:27021")
	shard2URL := ffEnvOr("MSHAKE_SHARD2_URL", "mongodb://127.0.0.1:27022")
	cfgURL := ffEnvOr("MSHAKE_CONFIGSVR_URL", "mongodb://127.0.0.1:27020")
	tgtURL := ffEnvOr("MSHAKE_TGT_URL", "mongodb://127.0.0.1:27019")

	mongos := ffDial(t, mongosURL)
	shard1 := ffDial(t, shard1URL)
	shard2 := ffDial(t, shard2URL)
	tgt := ffDial(t, tgtURL)
	ctx := context.Background()

	var hello bson.M
	if err := mongos.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		t.Fatalf("hello on mongos: %v", err)
	}
	if hello["msg"] != "isdbgrid" {
		t.Skipf("%s is not a mongos; shard-scope precheck needs a sharded cluster", mongosURL)
	}

	const db, coll = "fb_ts_shard_it", "c1"
	const ns = db + "." + coll
	const sentinel = "MUST_SURVIVE_PRECHECK"
	admin := mongos.Database("admin")

	// sharded full sync refuses to run while the balancer is on. Restore it only if
	// this test is the one that turned it off -- starting it on a cluster where the
	// operator had disabled it would change shared state the test never owned.
	var balancer bson.M
	if err := admin.RunCommand(ctx, bson.D{{Key: "balancerStatus", Value: 1}}).Decode(&balancer); err != nil {
		t.Fatalf("balancerStatus: %v", err)
	}
	if balancer["mode"] == "full" {
		if err := admin.RunCommand(ctx, bson.D{{Key: "balancerStop", Value: 1}}).Err(); err != nil {
			t.Fatalf("balancerStop: %v", err)
		}
		t.Cleanup(func() { _ = admin.RunCommand(ctx, bson.D{{Key: "balancerStart", Value: 1}}).Err() })
	}

	_ = mongos.Database(db).Drop(ctx)
	_ = tgt.Database(db).Drop(ctx)
	_ = shard1.Database("mongoshake").Collection("ckpt_fb_ts_shard").Drop(ctx)
	t.Cleanup(func() {
		_ = mongos.Database(db).Drop(ctx)
		_ = tgt.Database(db).Drop(ctx)
	})

	// pin the database to shard2, then create an UNSHARDED time-series collection:
	// it exists on shard2 only, which is exactly the precheck's blind spot
	for _, cmd := range []bson.D{
		{{Key: "enableSharding", Value: db}},
		{{Key: "movePrimary", Value: db}, {Key: "to", Value: "shard2"}},
	} {
		if err := admin.RunCommand(ctx, cmd).Err(); err != nil {
			t.Skipf("cannot pin database to shard2 (are both shards present?): %v", err)
		}
	}
	if err := mongos.Database(db).RunCommand(ctx, bson.D{
		{Key: "create", Value: coll},
		{Key: "timeseries", Value: bson.D{
			{Key: "timeField", Value: "when"},
			{Key: "metaField", Value: "meta"},
			{Key: "granularity", Value: "seconds"},
		}},
	}).Err(); err != nil {
		t.Skipf("cannot create timeseries collection (source may not support it): %v", err)
	}

	// fixture self-check: present on shard2, absent on shard1. Without this the
	// "shard1;shard2" case could pass for the wrong reason (collection on both).
	if !fbTsShardHasColl(t, shard2, db, coll) {
		t.Fatalf("fixture: collection missing on shard2, the primary shard")
	}
	if fbTsShardHasColl(t, shard1, db, coll) {
		t.Fatalf("fixture: collection also visible on shard1; the shard-order case would be vacuous")
	}

	tpl, err := os.ReadFile(filepath.Join(ffRepoRoot(t), "conf", "collector.conf"))
	if err != nil {
		t.Fatalf("read conf template: %v", err)
	}

	cases := []struct {
		name    string
		srcURLs string
		mongos  string
	}{
		// the reported bug: first shard has no such collection, second one does
		{"shard1_then_shard2", shard1URL + ";" + shard2URL, ""},
		// control: the collection's own shard comes first (rejected even before the fix)
		{"shard2_then_shard1", shard2URL + ";" + shard1URL, ""},
		// mongos configured: full sync reads mongos, so the precheck must too
		{"mongos_scope", shard1URL + ";" + shard2URL, mongosURL},
		// mongo_urls may be empty when mongo_s_url is set (sanitize.go allows it);
		// scanning mongo_urls instead of mongos would then skip the check entirely
		{"mongos_only_no_mongo_urls", "", mongosURL},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// re-seed the target so each case starts from a known, non-empty state
			_ = tgt.Database(db).Drop(ctx)
			if _, err := tgt.Database(db).Collection(coll).InsertOne(ctx,
				bson.M{"_id": "sentinel", "v": sentinel}); err != nil {
				t.Fatalf("seed target sentinel: %v", err)
			}

			logDir := t.TempDir()
			confStr := string(tpl)
			set := func(key, value string) {
				re := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(key) + `\s*=.*$`)
				if !re.MatchString(confStr) {
					confStr += "\n" + key + " = " + value + "\n"
					return
				}
				confStr = re.ReplaceAllString(confStr, key+" = "+value)
			}
			set("id", "fb_ts_shard_it")
			set("sync_mode", "full")
			set("mongo_urls", tc.srcURLs)
			set("mongo_cs_url", cfgURL)
			set("mongo_s_url", tc.mongos)
			set("mongo_connect_mode", "standalone")
			set("tunnel", "direct")
			set("tunnel.address", tgtURL)
			set("incr_sync.mongo_fetch_method", "oplog")
			set("filter.namespace.white", ns)
			set("filter.ddl_enable", "false")
			set("full_sync.field.blacklist", ns+":when")
			set("full_sync.collection_exist_drop", "true")
			set("checkpoint.storage.collection", "ckpt_fb_ts_shard")
			set("checkpoint.storage.url", shard1URL)
			set("full_sync.http_port", strconv.Itoa(19801+10*i))
			set("incr_sync.http_port", strconv.Itoa(19800+10*i))
			set("prom.http_port", strconv.Itoa(19802+10*i))
			set("system_profile_port", strconv.Itoa(19850+10*i))
			set("log.dir", logDir)
			set("log.file", "collector-fbtsshard.log")
			set("tunnel.kafka.producer.max_message_bytes", "18874368")
			confPath := filepath.Join(logDir, "collector-fbtsshard.conf")
			if err := os.WriteFile(confPath, []byte(confStr), 0o644); err != nil {
				t.Fatalf("write conf: %v", err)
			}

			cmd := exec.Command("go", "run", "./cmd/collector", "-conf="+confPath)
			cmd.Dir = ffRepoRoot(t)
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			var out bytes.Buffer
			cmd.Stdout = &out
			cmd.Stderr = &out
			if err := cmd.Start(); err != nil {
				t.Fatalf("start collector: %v", err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			diag := filepath.Join(ffRepoRoot(t), "diagnostic")
			_, diagStatErr := os.Stat(diag)
			t.Cleanup(func() {
				if cmd.Process != nil {
					_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
				}
				if os.IsNotExist(diagStatErr) {
					_ = os.RemoveAll(diag)
				}
			})

			var waitErr error
			select {
			case waitErr = <-done:
				// expected: sanitize rejects the timeseries projection
			case <-time.After(ffTO):
				t.Fatalf("collector did not exit; timeseries projection was not rejected. output:\n%s", out.String())
			}

			// the point of the round-5 finding: the target must be untouched. Checked
			// before the message so a regression reports the data damage, not just a
			// missing log line (a run that drops the target and fails later also exits).
			var got []bson.M
			cur, err := tgt.Database(db).Collection(coll).Find(ctx, bson.M{})
			if err != nil {
				t.Fatalf("read target after rejection: %v", err)
			}
			if err := cur.All(ctx, &got); err != nil {
				t.Fatalf("decode target after rejection: %v", err)
			}
			if len(got) != 1 || got[0]["v"] != sentinel {
				t.Fatalf("target was modified before the precheck rejected the config; got %v", got)
			}
			if !strings.Contains(out.String(), "is not supported on time-series collection") {
				t.Fatalf("expected timeseries rejection (wait err: %v), got:\n%s", waitErr, out.String())
			}
		})
	}
}
