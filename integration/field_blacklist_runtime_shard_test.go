//go:build integration

// Guards review #1066 round-4 P1: the source collection is sharded by a blacklisted
// field AFTER the collector started, so the startup config.collections check passed.
// Every subsequent insert carries the excluded shard key in documentKey, which is
// serialized to the wire independently of the projected Object -- projecting "o" alone
// still leaks the value. The filter must halt the syncer instead.
//
// The output scan below covers BOTH "o" and "documentKey": it searches the raw tunnel
// bytes for a marker that only ever exists in the excluded field, so either serialization
// path leaking it fails the test.
//
// Requires the local sharded cluster (mongos + two shard replica sets); the collector
// watches shard1 directly, which is a replica set and therefore supports change streams.
//
// Run: go test -tags integration ./integration -run TestFieldBlacklistRuntimeShardInsert -v -timeout 8m
package integration

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type fbShardProc struct {
	cmd     *exec.Cmd
	done    chan error
	logPath string
}

func (p *fbShardProc) exitedWithin(d time.Duration) bool {
	select {
	case <-p.done:
		return true
	case <-time.After(d):
		return false
	}
}

func (p *fbShardProc) kill() {
	if p.cmd != nil && p.cmd.Process != nil {
		_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
	}
	time.Sleep(300 * time.Millisecond)
}

func TestFieldBlacklistRuntimeShardInsert(t *testing.T) {
	mongosURL := ffEnvOr("MSHAKE_MONGOS_URL", "mongodb://127.0.0.1:27018")
	shardURL := ffEnvOr("MSHAKE_SHARD1_URL", "mongodb://127.0.0.1:27021")
	mongos := ffDial(t, mongosURL)
	shard := ffDial(t, shardURL)
	ctx := context.Background()

	var hello bson.M
	if err := mongos.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		t.Fatalf("hello on mongos: %v", err)
	}
	if hello["msg"] != "isdbgrid" {
		t.Skipf("%s is not a mongos; runtime sharding needs a sharded cluster", mongosURL)
	}
	var shHello bson.M
	if err := shard.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&shHello); err != nil {
		t.Fatalf("hello on shard: %v", err)
	}
	if shHello["setName"] == nil {
		t.Skipf("shard %s is not a replica set; change streams unavailable", shardURL)
	}

	const db, coll = "fb_shard_it", "c1"
	const ns = db + "." + coll
	admin := mongos.Database("admin")
	_ = mongos.Database(db).Drop(ctx)
	_ = shard.Database("mongoshake").Collection("ckpt_fb_shard").Drop(ctx)

	// pin the database to shard1 so every write below is visible in shard1's change stream
	for _, cmd := range []bson.D{
		{{Key: "enableSharding", Value: db}},
		{{Key: "movePrimary", Value: db}, {Key: "to", Value: "shard1"}},
	} {
		if err := admin.RunCommand(ctx, cmd).Err(); err != nil {
			t.Skipf("cannot prepare sharded database (is shard1 present?): %v", err)
		}
	}
	if err := mongos.Database(db).RunCommand(ctx, bson.D{{Key: "create", Value: coll}}).Err(); err != nil {
		t.Fatalf("create unsharded collection: %v", err)
	}
	t.Cleanup(func() { _ = mongos.Database(db).Drop(ctx) })

	logDir := t.TempDir()
	outFile := filepath.Join(logDir, "stream.bin")
	tpl, err := os.ReadFile(filepath.Join(ffRepoRoot(t), "conf", "collector.conf"))
	if err != nil {
		t.Fatalf("read conf template: %v", err)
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
	set("id", "fb_shard_it")
	set("sync_mode", "incr")
	set("mongo_urls", shardURL)
	set("mongo_connect_mode", "standalone")
	set("tunnel", "file")
	set("tunnel.address", outFile)
	set("incr_sync.mongo_fetch_method", "change_stream")
	set("incr_sync.change_stream.watch_full_document", "false")
	set("filter.namespace.white", ns)
	set("filter.ddl_enable", "false") // the guard must not depend on DDL sync
	set("full_sync.field.blacklist", ns+":big")
	set("incr_sync.field.blacklist", ns+":big")
	set("checkpoint.storage.collection", "ckpt_fb_shard")
	set("checkpoint.storage.url", shardURL)
	set("checkpoint.interval", "1000")
	set("checkpoint.start_position", time.Now().UTC().Format("2006-01-02T15:04:05Z"))
	set("incr_sync.worker", "1")
	set("full_sync.http_port", "19381")
	set("incr_sync.http_port", "19380")
	set("prom.http_port", "19382")
	set("system_profile_port", "19480")
	set("log.dir", logDir)
	set("log.file", "collector-fbshard.log")
	set("tunnel.kafka.producer.max_message_bytes", "18874368")
	confPath := filepath.Join(logDir, "collector-fbshard.conf")
	if err := os.WriteFile(confPath, []byte(confStr), 0o644); err != nil {
		t.Fatalf("write conf: %v", err)
	}

	cmd := exec.Command("go", "run", "./cmd/collector", "-conf="+confPath)
	cmd.Dir = ffRepoRoot(t)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start collector: %v", err)
	}
	proc := &fbShardProc{cmd: cmd, done: make(chan error, 1), logPath: filepath.Join(logDir, "collector-fbshard.log")}
	go func() { proc.done <- cmd.Wait() }()
	diag := filepath.Join(ffRepoRoot(t), "diagnostic")
	_, diagStatErr := os.Stat(diag)
	t.Cleanup(func() {
		proc.kill()
		if os.IsNotExist(diagStatErr) {
			_ = os.RemoveAll(diag)
		}
		if data, err := os.ReadFile(proc.logPath); err == nil && len(data) > 0 {
			lines := strings.Split(string(data), "\n")
			if len(lines) > 40 {
				lines = lines[len(lines)-40:]
			}
			t.Logf("collector log tail:\n%s", strings.Join(lines, "\n"))
		}
	})

	time.Sleep(8 * time.Second)

	// phase 1: still unsharded -- the projected insert must reach the tunnel, proving the
	// pipeline is live and that a later failure is the guard rather than a dead collector
	if _, err := mongos.Database(db).Collection(coll).InsertOne(ctx, bson.M{
		"_id": 1, "small": "KEEP_BEFORE_SHARD", "big": "LEAK_BEFORE_SHARD",
	}); err != nil {
		t.Fatalf("insert before sharding: %v", err)
	}
	var data []byte
	deadline := time.Now().Add(ffTO)
	for time.Now().Before(deadline) {
		data, _ = os.ReadFile(outFile)
		if bytes.Contains(data, []byte("KEEP_BEFORE_SHARD")) {
			break
		}
		time.Sleep(ffPoll)
	}
	if !bytes.Contains(data, []byte("KEEP_BEFORE_SHARD")) {
		t.Fatalf("projected insert never reached the file tunnel; cannot judge the guard")
	}
	if bytes.Contains(data, []byte("LEAK_BEFORE_SHARD")) {
		t.Fatalf("blacklisted field leaked before sharding")
	}

	// phase 2: shard by the blacklisted field at runtime
	if err := mongos.Database(db).RunCommand(ctx, bson.D{
		{Key: "createIndexes", Value: coll},
		{Key: "indexes", Value: []bson.D{{
			{Key: "key", Value: bson.D{{Key: "big", Value: 1}}},
			{Key: "name", Value: "big_1"},
		}}},
	}).Err(); err != nil {
		t.Fatalf("create shard key index: %v", err)
	}
	if err := admin.RunCommand(ctx, bson.D{
		{Key: "shardCollection", Value: ns},
		{Key: "key", Value: bson.D{{Key: "big", Value: 1}}},
	}).Err(); err != nil {
		t.Fatalf("shardCollection: %v", err)
	}
	if _, err := mongos.Database(db).Collection(coll).InsertOne(ctx, bson.M{
		"_id": 2, "small": "KEEP_AFTER_SHARD", "big": "LEAK_AFTER_SHARD",
	}); err != nil {
		t.Fatalf("insert after sharding: %v", err)
	}

	if !proc.exitedWithin(ffTO) {
		t.Fatalf("collector kept running after the source was sharded by the blacklisted field; " +
			"the insert documentKey guard did not fire")
	}
	logData, _ := os.ReadFile(proc.logPath)
	if !strings.Contains(string(logData), "documentKey field[big]") ||
		!strings.Contains(string(logData), "excluded by the projection") {
		t.Fatalf("collector exited but not via the documentKey guard. log:\n%s", logData)
	}
	data, _ = os.ReadFile(outFile)
	if bytes.Contains(data, []byte("LEAK_AFTER_SHARD")) {
		t.Fatalf("excluded shard key reached the tunnel (o or documentKey) after runtime sharding")
	}
}
