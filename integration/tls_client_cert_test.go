//go:build integration

// End-to-end regression for #1096: config-file TLS client certificates across
// three independent MongoDB endpoints.
//
// Fixture (created with an isolated mongo:7.0 container per role, removed on cleanup):
//
//   - source: single-node replica set, mTLS + MONGODB-X509 only user; collector
//     uses source config cert/key and URI authMechanism=MONGODB-X509.
//   - target: standalone mTLS + SCRAM user, direct tunnel with target config pair.
//   - checkpoint: independent single-node replica set, mTLS + SCRAM user with
//     master_quorum enabled; checkpoint/quorum use checkpoint config pair.
//
// It asserts full sync, oplog replay, checkpoint persistence, quorum election,
// checkpoint/quorum session recovery after a container restart, and startup
// failure when the checkpoint role certificate is omitted.
//
// Run with:
//
//	go test -tags integration ./integration -run TestTLSClientCertificateThreeEndpoints -v -timeout 10m
//
// Requires a working local docker; skips otherwise. Containers are
// mshake-tls-src/tgt/ckpt on ports 27301-27303.
package integration

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	utils "github.com/alibaba/MongoShake/v2/common"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

const (
	tlsItSrcPort  = 27301
	tlsItTgtPort  = 27302
	tlsItCkptPort = 27303
	tlsItSrcRS    = "tlsitsrc"
	tlsItCkptRS   = "tlsitckpt"
	tlsItImage    = "mongo:7.0"
	tlsItDB       = "tls_it_db"
	tlsItColl     = "tls_it_coll"
	tlsItCkptColl = "tls_it_ckpt"
	tlsItAdmin    = "tlsadmin"
	tlsItPass     = "TlsPass123!"
	tlsItSrcCN    = "mongoshake-source-client"
)

type tlsItCerts struct {
	dir       string
	ca        string // server CA trusted by clients and configured as root CA
	server    string
	src       string
	tgt       string
	ckpt      string
	srcTrust  string // CA bundle accepted by the source server
	tgtTrust  string // CA bundle accepted by the target server
	ckptTrust string // CA bundle accepted by the checkpoint server
	keyfile   string
}

type tlsItCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	der  []byte
	path string
}

func tlsItDocker(t *testing.T, args ...string) {
	t.Helper()
	if out, err := exec.Command("docker", args...).CombinedOutput(); err != nil {
		t.Fatalf("docker %v failed: %v\n%s", args, err, out)
	}
}

func tlsItWritePEM(t *testing.T, path string, certDER, keyDER []byte, mode os.FileMode) {
	t.Helper()
	var buf []byte
	buf = append(buf, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})...)
	if keyDER != nil {
		buf = append(buf, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})...)
	}
	if err := os.WriteFile(path, buf, mode); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func tlsItNewCerts(t *testing.T) tlsItCerts {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "mshake-tls-it-certs-")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	makeCA := func(name string, serial int64) tlsItCA {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(serial),
			Subject:               pkix.Name{CommonName: name},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(24 * time.Hour),
			KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
			BasicConstraintsValid: true,
			IsCA:                  true,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
		if err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, name+".pem")
		tlsItWritePEM(t, path, der, nil, 0o644)
		return tlsItCA{cert: cert, key: key, der: der, path: path}
	}

	serverCA := makeCA("ca-server", 1)
	srcCA := makeCA("ca-source", 2)
	tgtCA := makeCA("ca-target", 3)
	ckptCA := makeCA("ca-checkpoint", 4)

	issue := func(signer tlsItCA, serial int64, cn string, server bool) string {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(serial),
			Subject:               pkix.Name{CommonName: cn},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(24 * time.Hour),
			KeyUsage:              x509.KeyUsageDigitalSignature,
			BasicConstraintsValid: true,
		}
		if server {
			tmpl.DNSNames = []string{"localhost"}
			tmpl.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
		} else {
			tmpl.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, signer.cert, &key.PublicKey, signer.key)
		if err != nil {
			t.Fatal(err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		name := fmt.Sprintf("%s.pem", strings.ReplaceAll(strings.ToLower(cn), "=", ""))
		if server {
			name = "server.pem"
		}
		path := filepath.Join(dir, name)
		tlsItWritePEM(t, path, der, keyDER, 0o644)
		return path
	}

	bundle := func(name string, cas ...tlsItCA) string {
		var buf bytes.Buffer
		for _, ca := range cas {
			if err := pem.Encode(&buf, &pem.Block{Type: "CERTIFICATE", Bytes: ca.der}); err != nil {
				t.Fatal(err)
			}
		}
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}

	certs := tlsItCerts{
		dir:       dir,
		ca:        serverCA.path,
		server:    issue(serverCA, 10, "localhost", true),
		src:       issue(srcCA, 11, tlsItSrcCN, false),
		tgt:       issue(tgtCA, 12, "mongoshake-target-client", false),
		ckpt:      issue(ckptCA, 13, "mongoshake-checkpoint-client", false),
		srcTrust:  bundle("trust-source.pem", serverCA, srcCA),
		tgtTrust:  bundle("trust-target.pem", serverCA, tgtCA),
		ckptTrust: bundle("trust-checkpoint.pem", serverCA, ckptCA),
	}
	raw := make([]byte, 756)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal(err)
	}
	certs.keyfile = filepath.Join(dir, "keyfile")
	if err := os.WriteFile(certs.keyfile, []byte(base64.StdEncoding.EncodeToString(raw)), 0o400); err != nil {
		t.Fatal(err)
	}
	return certs
}

func tlsItTLSConfig(t *testing.T, certs tlsItCerts, clientPEM string) *tls.Config {
	t.Helper()
	caPEM, err := os.ReadFile(certs.ca)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		t.Fatal("invalid CA PEM")
	}
	cert, err := tls.LoadX509KeyPair(clientPEM, clientPEM)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{cert}}
}

func tlsItDial(t *testing.T, uri string, certs tlsItCerts, clientPEM string) *mongo.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	opts := options.Client().ApplyURI(uri).SetTLSConfig(tlsItTLSConfig(t, certs, clientPEM))
	client, err := mongo.Connect(ctx, opts)
	if err != nil {
		t.Fatalf("connect %s: %v", uri, err)
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		t.Fatalf("ping %s: %v", uri, err)
	}
	t.Cleanup(func() { _ = client.Disconnect(context.Background()) })
	return client
}

func tlsItWaitReachable(t *testing.T, port int, certs tlsItCerts, clientPEM string) {
	t.Helper()
	uri := fmt.Sprintf("mongodb://127.0.0.1:%d/?tls=true&directConnection=true", port)
	deadline := time.Now().Add(90 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		client, err := mongo.Connect(ctx,
			options.Client().ApplyURI(uri).SetTLSConfig(tlsItTLSConfig(t, certs, clientPEM)))
		if err == nil {
			err = client.Database("admin").RunCommand(ctx, bson.D{{"hello", 1}}).Err()
			_ = client.Disconnect(context.Background())
		}
		cancel()
		if err == nil {
			return
		}
		last = err
		time.Sleep(time.Second)
	}
	t.Fatalf("port %d never reachable: %v", port, last)
}

func tlsItStartNode(t *testing.T, name string, port int, replSet string, certs tlsItCerts, mechanisms, trustCA string) {
	t.Helper()
	dataDir, err := os.MkdirTemp("/tmp", "mshake-tls-it-data-")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dataDir, 0o777); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dataDir) })
	args := []string{"run", "-d", "--name", name, "--network", "host",
		"-v", certs.dir + ":/certs:ro", "-v", dataDir + ":/data/db", tlsItImage,
		"--bind_ip", "127.0.0.1", "--port", fmt.Sprint(port), "--auth",
		"--tlsMode", "requireTLS", "--tlsCertificateKeyFile", "/certs/server.pem",
		"--tlsCAFile", trustCA,
		"--setParameter", "authenticationMechanisms=" + mechanisms,
	}
	if replSet != "" {
		args = append(args, "--replSet", replSet, "--keyFile", "/certs/keyfile")
	}
	tlsItDocker(t, args...)
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-f", name).Run() })
}

func tlsItInitReplSet(t *testing.T, port int, replSet string, certs tlsItCerts, clientPEM string) {
	t.Helper()
	uri := fmt.Sprintf("mongodb://127.0.0.1:%d/?tls=true&directConnection=true", port)
	client := tlsItDial(t, uri, certs, clientPEM)
	cmd := bson.D{{"replSetInitiate", bson.M{
		"_id": replSet,
		"members": bson.A{bson.M{
			"_id": 0, "host": fmt.Sprintf("127.0.0.1:%d", port),
		}},
	}}}
	if err := client.Database("admin").RunCommand(context.Background(), cmd).Err(); err != nil {
		t.Fatalf("replSetInitiate %s: %v", replSet, err)
	}
	deadline := time.Now().Add(60 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		var hello bson.M
		err := client.Database("admin").RunCommand(context.Background(), bson.D{{"hello", 1}}).Decode(&hello)
		if err == nil {
			if primary, _ := hello["isWritablePrimary"].(bool); primary {
				return
			}
		} else {
			last = err
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("replSet %s never became primary: %v", replSet, last)
}

func tlsItCreateAdmin(t *testing.T, port int, certs tlsItCerts, clientPEM string) {
	t.Helper()
	uri := fmt.Sprintf("mongodb://127.0.0.1:%d/?tls=true&directConnection=true", port)
	client := tlsItDial(t, uri, certs, clientPEM)
	cmd := bson.D{
		{"createUser", tlsItAdmin},
		{"pwd", tlsItPass},
		{"roles", bson.A{bson.M{"role": "root", "db": "admin"}}},
	}
	err := client.Database("admin").RunCommand(context.Background(), cmd).Err()
	if err != nil && !strings.Contains(strings.ToLower(err.Error()), "already exists") {
		t.Fatalf("create admin user on %d: %v", port, err)
	}
}

func tlsItCreateX509User(t *testing.T, certs tlsItCerts) {
	t.Helper()
	uri := fmt.Sprintf("mongodb://%s:%s@127.0.0.1:%d/?tls=true&directConnection=true&authSource=admin",
		tlsItAdmin, tlsItPass, tlsItSrcPort)
	client := tlsItDial(t, uri, certs, certs.src)
	cmd := bson.D{
		{"createUser", "CN=" + tlsItSrcCN},
		{"roles", bson.A{bson.M{"role": "root", "db": "admin"}}},
		{"mechanisms", bson.A{"MONGODB-X509"}},
	}
	err := client.Database("$external").RunCommand(context.Background(), cmd).Err()
	if err != nil && !strings.Contains(strings.ToLower(err.Error()), "already exists") {
		t.Fatalf("create X.509 user: %v", err)
	}
}

func tlsItSetConf(t *testing.T, confPath string, values map[string]string) {
	t.Helper()
	tpl, err := os.ReadFile(filepath.Join(repoRoot(t), "conf", "collector.conf"))
	if err != nil {
		t.Fatal(err)
	}
	conf := string(tpl)
	for key, value := range values {
		re := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(key) + `\s*=.*$`)
		if re.MatchString(conf) {
			conf = re.ReplaceAllString(conf, strings.ReplaceAll(key+" = "+value, "$", "$$"))
		} else {
			conf += "\n" + key + " = " + value + "\n"
		}
	}
	if err := os.WriteFile(confPath, []byte(conf), 0o644); err != nil {
		t.Fatal(err)
	}
}

func tlsItWriteCollectorConf(t *testing.T, logDir string, certs tlsItCerts, includeCheckpointCert, masterQuorum bool) string {
	t.Helper()
	srcURI := fmt.Sprintf("mongodb://127.0.0.1:%d/?tls=true&directConnection=true&authMechanism=MONGODB-X509&authSource=$external", tlsItSrcPort)
	tgtURI := fmt.Sprintf("mongodb://%s:%s@127.0.0.1:%d/?tls=true&directConnection=true&authSource=admin",
		tlsItAdmin, tlsItPass, tlsItTgtPort)
	ckptURI := fmt.Sprintf("mongodb://%s:%s@127.0.0.1:%d/?tls=true&directConnection=true&authSource=admin",
		tlsItAdmin, tlsItPass, tlsItCkptPort)
	values := map[string]string{
		"id":                                "tls_it",
		"sync_mode":                         "all",
		"mongo_urls":                        srcURI,
		"mongo_connect_mode":                "primary",
		"mongo_ssl_root_ca_file":            certs.ca,
		"mongo_ssl_client_cert_file":        certs.src,
		"mongo_ssl_client_key_file":         certs.src,
		"tunnel":                            "direct",
		"tunnel.address":                    tgtURI,
		"tunnel.mongo_ssl_root_ca_file":     certs.ca,
		"tunnel.mongo_ssl_client_cert_file": certs.tgt,
		"tunnel.mongo_ssl_client_key_file":  certs.tgt,
		"checkpoint.storage.url":            ckptURI,
		"checkpoint.storage.url.mongo_ssl_root_ca_file": certs.ca,
		"checkpoint.storage.collection":                 tlsItCkptColl,
		"checkpoint.interval":                           "1000",
		"checkpoint.start_position":                     time.Now().UTC().Format("2006-01-02T15:04:05Z"),
		"master_quorum":                                 fmt.Sprint(masterQuorum),
		"master_quorum.election_id":                     primitive.NewObjectID().Hex(),
		"filter.namespace.white":                        tlsItDB + "." + tlsItColl,
		"full_sync.http_port":                           "19410",
		"incr_sync.http_port":                           "19411",
		"prom.http_port":                                "19412",
		"system_profile_port":                           "19413",
		"log.dir":                                       logDir,
		"log.file":                                      "collector-it.log",
		"log.level":                                     "info",
		"log.flush":                                     "true",
		"tunnel.kafka.producer.max_message_bytes":       "18874368",
	}
	if includeCheckpointCert {
		values["checkpoint.storage.url.mongo_ssl_client_cert_file"] = certs.ckpt
		values["checkpoint.storage.url.mongo_ssl_client_key_file"] = certs.ckpt
	}
	path := filepath.Join(logDir, "collector-tls.conf")
	tlsItSetConf(t, path, values)
	return path
}

func tlsItReadLog(p *collectorProc) string {
	body, _ := os.ReadFile(filepath.Join(p.logDir, "collector-it.log"))
	console, _ := os.ReadFile(filepath.Join(p.logDir, consoleLogName))
	return string(body) + "\n" + string(console)
}

func tlsItWaitLog(t *testing.T, p *collectorProc, needle string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if strings.Contains(tlsItReadLog(p), needle) {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	p.dumpLog(t)
	t.Fatalf("collector log never contained %q", needle)
}

func tlsItWaitDocCount(t *testing.T, p *collectorProc, client *mongo.Client, db, coll string, want int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		n, err := client.Database(db).Collection(coll).CountDocuments(context.Background(), bson.M{})
		if err == nil && n >= want {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	if p != nil {
		p.dumpLog(t)
	}
	t.Fatalf("target collection %s.%s never reached %d documents", db, coll, want)
}

func tlsItOplogTs(t *testing.T, src *mongo.Client, id interface{}) int64 {
	t.Helper()
	var rec struct {
		Ts primitive.Timestamp `bson:"ts"`
	}
	opts := options.FindOne().SetSort(bson.D{{Key: "$natural", Value: -1}})
	err := src.Database("local").Collection("oplog.rs").FindOne(context.Background(),
		bson.M{"ns": tlsItDB + "." + tlsItColl, "op": "i", "o._id": id}, opts).Decode(&rec)
	if err != nil {
		t.Fatalf("read oplog timestamp for _id=%v: %v", id, err)
	}
	return utils.TimeStampToInt64(rec.Ts)
}

func tlsItWaitCheckpointAtLeast(t *testing.T, p *collectorProc, ckpt *mongo.Client, name string, want int64, timeout time.Duration) int64 {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last int64
	for time.Now().Before(deadline) {
		var doc struct {
			Name string `bson:"name"`
			Ckpt int64  `bson:"ckpt"`
		}
		err := ckpt.Database("mongoshake").Collection(tlsItCkptColl).
			FindOne(context.Background(), bson.M{"name": name}).Decode(&doc)
		if err == nil {
			last = doc.Ckpt
			if doc.Ckpt >= want {
				return doc.Ckpt
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	if p != nil {
		p.dumpLog(t)
	}
	t.Fatalf("checkpoint %q never reached %d (last=%d)", name, want, last)
	return 0
}

type tlsItElection struct {
	PID       int   `bson:"pid"`
	Heartbeat int64 `bson:"heartbeat"`
}

func tlsItReadElection(t *testing.T, ckpt *mongo.Client) (tlsItElection, bool) {
	t.Helper()
	var doc tlsItElection
	err := ckpt.Database("mongoshake").Collection("election").
		FindOne(context.Background(), bson.M{}).Decode(&doc)
	if err != nil {
		return doc, false
	}
	return doc, true
}

func tlsItWaitElectionHeartbeatAfter(t *testing.T, ckpt *mongo.Client, after int64, timeout time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if doc, ok := tlsItReadElection(t, ckpt); ok && doc.Heartbeat > after {
			return true
		}
		time.Sleep(500 * time.Millisecond)
	}
	return false
}

func tlsItWaitElectionPIDChange(t *testing.T, ckpt *mongo.Client, oldPID int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if doc, ok := tlsItReadElection(t, ckpt); ok && doc.PID != oldPID {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("quorum election pid never changed from %d", oldPID)
}

func tlsItOverrideConf(t *testing.T, path string, values map[string]string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	conf := string(raw)
	for key, value := range values {
		re := regexp.MustCompile(`(?m)^` + regexp.QuoteMeta(key) + `\s*=.*$`)
		replacement := strings.ReplaceAll(key+" = "+value, "$", "$$")
		if !re.MatchString(conf) {
			t.Fatalf("config key %s not present", key)
		}
		conf = re.ReplaceAllString(conf, replacement)
	}
	if err := os.WriteFile(path, []byte(conf), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestTLSClientCertificateThreeEndpoints(t *testing.T) {
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker not available")
	}
	if out, err := exec.Command("docker", "info").CombinedOutput(); err != nil {
		t.Skipf("docker daemon not usable: %v\n%s", err, out)
	}
	certs := tlsItNewCerts(t)
	tlsItStartNode(t, "mshake-tls-src", tlsItSrcPort, tlsItSrcRS, certs, "SCRAM-SHA-256,MONGODB-X509", "/certs/"+filepath.Base(certs.srcTrust))
	tlsItStartNode(t, "mshake-tls-tgt", tlsItTgtPort, "", certs, "SCRAM-SHA-256", "/certs/"+filepath.Base(certs.tgtTrust))
	tlsItStartNode(t, "mshake-tls-ckpt", tlsItCkptPort, tlsItCkptRS, certs, "SCRAM-SHA-256", "/certs/"+filepath.Base(certs.ckptTrust))
	tlsItWaitReachable(t, tlsItSrcPort, certs, certs.src)
	tlsItWaitReachable(t, tlsItTgtPort, certs, certs.tgt)
	tlsItWaitReachable(t, tlsItCkptPort, certs, certs.ckpt)
	tlsItInitReplSet(t, tlsItSrcPort, tlsItSrcRS, certs, certs.src)
	tlsItInitReplSet(t, tlsItCkptPort, tlsItCkptRS, certs, certs.ckpt)
	tlsItCreateAdmin(t, tlsItSrcPort, certs, certs.src)
	tlsItCreateAdmin(t, tlsItTgtPort, certs, certs.tgt)
	tlsItCreateAdmin(t, tlsItCkptPort, certs, certs.ckpt)
	tlsItCreateX509User(t, certs)

	srcClient := tlsItDial(t, fmt.Sprintf("mongodb://%s:%s@127.0.0.1:%d/?tls=true&directConnection=true&authSource=admin",
		tlsItAdmin, tlsItPass, tlsItSrcPort), certs, certs.src)
	tgtClient := tlsItDial(t, fmt.Sprintf("mongodb://%s:%s@127.0.0.1:%d/?tls=true&directConnection=true&authSource=admin",
		tlsItAdmin, tlsItPass, tlsItTgtPort), certs, certs.tgt)
	ckptClient := tlsItDial(t, fmt.Sprintf("mongodb://%s:%s@127.0.0.1:%d/?tls=true&directConnection=true&authSource=admin",
		tlsItAdmin, tlsItPass, tlsItCkptPort), certs, certs.ckpt)

	if _, err := srcClient.Database(tlsItDB).Collection(tlsItColl).InsertMany(context.Background(),
		[]interface{}{bson.M{"_id": 1, "v": "seed1"}, bson.M{"_id": 2, "v": "seed2"}}); err != nil {
		t.Fatalf("seed source: %v", err)
	}

	logDir := t.TempDir()
	confPath := tlsItWriteCollectorConf(t, logDir, certs, true, true)
	proc := startCollector(t, confPath, logDir)
	t.Cleanup(func() { proc.kill() })

	tlsItWaitDocCount(t, proc, tgtClient, tlsItDB, tlsItColl, 2, 2*time.Minute)
	tlsItWaitLog(t, proc, "stage=incr", 90*time.Second)
	if _, err := srcClient.Database(tlsItDB).Collection(tlsItColl).InsertOne(context.Background(),
		bson.M{"_id": 3, "v": "incr3"}); err != nil {
		t.Fatal(err)
	}
	tlsItWaitDocCount(t, proc, tgtClient, tlsItDB, tlsItColl, 3, 90*time.Second)

	// quorum election document must exist and checkpoint must persist
	deadline := time.Now().Add(60 * time.Second)
	var electionBefore int64
	var electionPID int
	for time.Now().Before(deadline) {
		if doc, ok := tlsItReadElection(t, ckptClient); ok && doc.Heartbeat > 0 {
			electionBefore = doc.Heartbeat
			electionPID = doc.PID
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if electionBefore == 0 {
		proc.dumpLog(t)
		t.Fatal("quorum election document was not created")
	}
	tlsItWaitLog(t, proc, "Record new checkpoint in MongoDB success", 90*time.Second)
	ckptBefore := tlsItWaitCheckpointAtLeast(t, proc, ckptClient, tlsItSrcRS, 1, 60*time.Second)

	// restart the checkpoint store: checkpoint and quorum clients must recover
	// and persist the oplog position after a new source write.
	tlsItDocker(t, "restart", "mshake-tls-ckpt")
	tlsItWaitReachable(t, tlsItCkptPort, certs, certs.ckpt)
	if !tlsItWaitElectionHeartbeatAfter(t, ckptClient, electionBefore, 60*time.Second) {
		proc.dumpLog(t)
		t.Fatal("quorum election heartbeat did not resume after checkpoint restart")
	}
	if _, err := srcClient.Database(tlsItDB).Collection(tlsItColl).InsertOne(context.Background(),
		bson.M{"_id": 4, "v": "after-restart"}); err != nil {
		t.Fatal(err)
	}
	tlsItWaitDocCount(t, proc, tgtClient, tlsItDB, tlsItColl, 4, 90*time.Second)
	// The persisted checkpoint is flushed when the next batch is consumed,
	// after the previous batch has been acknowledged by the target writers,
	// and it stays below a still-pending batch. Two follow-up writes make the
	// durable checkpoint cover doc4 without waiting for the filter-only flush.
	for i, id := range []int{41, 42} {
		if _, err := srcClient.Database(tlsItDB).Collection(tlsItColl).InsertOne(context.Background(),
			bson.M{"_id": id, "v": "flush-ckpt4"}); err != nil {
			t.Fatal(err)
		}
		tlsItWaitDocCount(t, proc, tgtClient, tlsItDB, tlsItColl, int64(5+i), 90*time.Second)
	}
	doc4Ts := tlsItOplogTs(t, srcClient, 4)
	ckptAfter := tlsItWaitCheckpointAtLeast(t, proc, ckptClient, tlsItSrcRS, doc4Ts, 90*time.Second)
	if ckptAfter <= ckptBefore {
		proc.dumpLog(t)
		t.Fatalf("checkpoint did not advance after restart: before=%d after=%d doc4Ts=%d", ckptBefore, ckptAfter, doc4Ts)
	}

	// A fresh collector process must build new checkpoint and quorum sessions
	// from the configured certificates and resume from the persisted checkpoint.
	oldPID := electionPID
	if doc, ok := tlsItReadElection(t, ckptClient); ok {
		oldPID = doc.PID
	}
	proc.kill()
	proc = startCollector(t, confPath, logDir)
	tlsItWaitElectionPIDChange(t, ckptClient, oldPID, 90*time.Second)
	if _, err := srcClient.Database(tlsItDB).Collection(tlsItColl).InsertOne(context.Background(),
		bson.M{"_id": 5, "v": "new-session"}); err != nil {
		t.Fatal(err)
	}
	tlsItWaitDocCount(t, proc, tgtClient, tlsItDB, tlsItColl, 7, 90*time.Second)
	for i, id := range []int{51, 52} {
		if _, err := srcClient.Database(tlsItDB).Collection(tlsItColl).InsertOne(context.Background(),
			bson.M{"_id": id, "v": "flush-ckpt5"}); err != nil {
			t.Fatal(err)
		}
		tlsItWaitDocCount(t, proc, tgtClient, tlsItDB, tlsItColl, int64(8+i), 90*time.Second)
	}
	doc5Ts := tlsItOplogTs(t, srcClient, 5)
	tlsItWaitCheckpointAtLeast(t, proc, ckptClient, tlsItSrcRS, doc5Ts, 90*time.Second)
	proc.kill()

	// negative: wrong-role certificates must fail on their isolated server trust
	// stores; the direct target probe fails before full sync starts.
	wrongTgtLog := t.TempDir()
	wrongTgtConf := tlsItWriteCollectorConf(t, wrongTgtLog, certs, true, false)
	tlsItOverrideConf(t, wrongTgtConf, map[string]string{
		"tunnel.mongo_ssl_client_cert_file": certs.src,
		"tunnel.mongo_ssl_client_key_file":  certs.src,
	})
	wrongTgt := startCollector(t, wrongTgtConf, wrongTgtLog)
	t.Cleanup(func() { wrongTgt.kill() })
	tlsItWaitLog(t, wrongTgt, "connect target tunnel mongodb", 60*time.Second)
	wrongTgt.kill()

	// negative: substituting the source certificate for the independent
	// checkpoint role must fail the checkpoint probe as well.
	wrongCkptLog := t.TempDir()
	wrongCkptConf := tlsItWriteCollectorConf(t, wrongCkptLog, certs, true, false)
	tlsItOverrideConf(t, wrongCkptConf, map[string]string{
		"checkpoint.storage.url.mongo_ssl_client_cert_file": certs.src,
		"checkpoint.storage.url.mongo_ssl_client_key_file":  certs.src,
	})
	wrongCkpt := startCollector(t, wrongCkptConf, wrongCkptLog)
	t.Cleanup(func() { wrongCkpt.kill() })
	tlsItWaitLog(t, wrongCkpt, "Connect checkpointStorageUrl", 60*time.Second)
	wrongCkpt.kill()

	// negative: omitting the independent checkpoint role certificate must not
	// silently start; the startup checkpoint probe must fail.
	negLogDir := t.TempDir()
	negConf := tlsItWriteCollectorConf(t, negLogDir, certs, false, false)
	neg := startCollector(t, negConf, negLogDir)
	t.Cleanup(func() { neg.kill() })
	tlsItWaitLog(t, neg, "Connect checkpointStorageUrl", 60*time.Second)
	neg.kill()
}
