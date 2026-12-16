//go:build integration

// Guards the non-direct transport path (review #1066 P1): with tunnel=file the
// collector ships the cached Raw bytes, so FieldFilter's projection must be re-encoded
// into Raw before dispatch. This exercises the real syncer pipeline (not just the
// reencode helper), so removing the reencodeFieldFiltered call site makes it fail.
//
// Run: go test -tags integration ./integration -run TestFieldBlacklistFileTunnel -v -timeout 5m
package integration

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func fbFileWriteConf(t *testing.T, srcURL, outFile, logDir string) string {
	t.Helper()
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
	set("id", "fb_file_it")
	set("sync_mode", "incr")
	set("mongo_urls", srcURL)
	set("mongo_connect_mode", "standalone")
	set("tunnel", "file")
	set("tunnel.address", outFile)
	set("incr_sync.mongo_fetch_method", "change_stream")
	set("incr_sync.change_stream.watch_full_document", "false")
	set("filter.namespace.white", "fb_file_it.c1")
	set("full_sync.field.blacklist", "fb_file_it.c1:big")
	set("incr_sync.field.blacklist", "fb_file_it.c1:big")
	set("checkpoint.storage.collection", "ckpt_fb_file")
	set("checkpoint.storage.url", srcURL)
	set("checkpoint.interval", "1000")
	set("checkpoint.start_position", time.Now().UTC().Format("2006-01-02T15:04:05Z"))
	set("incr_sync.worker", "1")
	set("full_sync.http_port", "19361")
	set("incr_sync.http_port", "19360")
	set("prom.http_port", "19362")
	set("system_profile_port", "19460")
	set("log.dir", logDir)
	set("log.file", "collector-fbfile.log")
	set("tunnel.kafka.producer.max_message_bytes", "18874368")

	path := filepath.Join(logDir, "collector-fbfile.conf")
	if err := os.WriteFile(path, []byte(confStr), 0o644); err != nil {
		t.Fatalf("write conf: %v", err)
	}
	return path
}

func TestFieldBlacklistFileTunnel(t *testing.T) {
	srcURL := ffEnvOr("MSHAKE_CS_SRC_URL", "mongodb://127.0.0.1:27030")
	src := ffDial(t, srcURL)
	ctx := context.Background()

	var hello bson.M
	if err := src.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		t.Fatalf("hello on source: %v", err)
	}
	if hello["setName"] == nil {
		t.Skipf("source %s is not a replica set; change streams unavailable", srcURL)
	}

	srcColl := src.Database("fb_file_it").Collection("c1")
	_ = srcColl.Drop(ctx)
	_ = src.Database("mongoshake").Collection("ckpt_fb_file").Drop(ctx)

	logDir := t.TempDir()
	outFile := filepath.Join(logDir, "stream.bin")
	confPath := fbFileWriteConf(t, srcURL, outFile, logDir)
	proc := ffStartCollector(t, confPath, logDir)
	t.Cleanup(func() { proc.kill(); proc.dumpLog(t) })

	time.Sleep(8 * time.Second)

	if _, err := srcColl.InsertOne(ctx, bson.M{
		"_id": 1, "small": "KEEP_MARKER_FB", "big": "LEAK_MARKER_FB",
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// wait until the projected document reaches the output file
	deadline := time.Now().Add(ffTO)
	var data []byte
	for time.Now().Before(deadline) {
		data, _ = os.ReadFile(outFile)
		if bytes.Contains(data, []byte("KEEP_MARKER_FB")) {
			break
		}
		time.Sleep(ffPoll)
	}
	if !bytes.Contains(data, []byte("KEEP_MARKER_FB")) {
		t.Fatalf("projected document never reached the file tunnel output")
	}
	if bytes.Contains(data, []byte("LEAK_MARKER_FB")) {
		t.Fatalf("file tunnel shipped the blacklisted field: Raw was not re-encoded after projection")
	}
}
