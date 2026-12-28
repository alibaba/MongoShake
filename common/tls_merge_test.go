package utils

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func writeTestClientKeyPair(t *testing.T, dir, name string, ca *testCA, serial int64) string {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate client key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(serial),
		Subject:               pkix.Name{CommonName: "mongoshake-test-client"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("create client certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal client key: %v", err)
	}

	var buf bytes.Buffer
	if err := pem.Encode(&buf, &pem.Block{Type: "CERTIFICATE", Bytes: der}); err != nil {
		t.Fatalf("encode client certificate: %v", err)
	}
	if err := pem.Encode(&buf, &pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}); err != nil {
		t.Fatalf("encode client key: %v", err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, buf.Bytes(), 0600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

func TestMergeTLSConfigWithRootCA(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t, "config-ca", 1, nil)
	otherCA := newTestCA(t, "other-ca", 2, nil)
	caFile := writeTestCerts(t, dir, "ca.pem", ca.der)

	now := time.Now()
	_, trustedDER := newTestLeaf(t, "db.example.com", 10, ca, now.Add(-time.Hour), now.Add(time.Hour))
	_, foreignDER := newTestLeaf(t, "db.example.com", 11, otherCA, now.Add(-time.Hour), now.Add(time.Hour))

	base := &tls.Config{
		Certificates: []tls.Certificate{{Certificate: [][]byte{trustedDER}}},
		MinVersion:   tls.VersionTLS12,
		ServerName:   "keep.example.com",
	}
	merged, err := MergeTLSConfigWithRootCA(base, caFile)
	if err != nil {
		t.Fatalf("merge TLS config: %v", err)
	}
	if len(merged.Certificates) != 1 || !bytes.Equal(merged.Certificates[0].Certificate[0], trustedDER) {
		t.Fatal("client certificate from the base config was not preserved")
	}
	if merged.MinVersion != tls.VersionTLS12 || merged.ServerName != "keep.example.com" {
		t.Fatal("non-verification TLS fields from the base config were not preserved")
	}
	if merged.VerifyConnection == nil || !merged.InsecureSkipVerify || merged.RootCAs == nil {
		t.Fatal("configured CA verification was not applied")
	}
	if base.RootCAs != nil || base.VerifyConnection != nil || base.InsecureSkipVerify {
		t.Fatal("base TLS config must not be mutated")
	}

	stateFor := func(der []byte) tls.ConnectionState {
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatalf("parse certificate: %v", err)
		}
		return tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}}
	}
	if err := merged.VerifyConnection(stateFor(trustedDER)); err != nil {
		t.Fatalf("trusted server certificate should verify: %v", err)
	}
	if err := merged.VerifyConnection(stateFor(foreignDER)); err == nil {
		t.Fatal("certificate from another CA must still be rejected")
	}
}

func TestMergeTLSConfigWithRootCANilBase(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t, "config-ca", 1, nil)
	caFile := writeTestCerts(t, dir, "ca.pem", ca.der)

	cfg, err := MergeTLSConfigWithRootCA(nil, caFile)
	if err != nil {
		t.Fatalf("merge TLS config: %v", err)
	}
	if len(cfg.Certificates) != 0 {
		t.Fatal("nil base should not invent a client certificate")
	}
	if cfg.VerifyConnection == nil || !cfg.InsecureSkipVerify || cfg.RootCAs == nil {
		t.Fatal("nil base should return the chain-verifying config")
	}
}

func TestBuildMongoClientOptionsPreservesURIClientCertificateAndAuth(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t, "config-ca", 1, nil)
	caFile := writeTestCerts(t, dir, "ca.pem", ca.der)
	clientPEM := writeTestClientKeyPair(t, dir, "client.pem", ca, 20)

	uri := fmt.Sprintf("mongodb://127.0.0.1:27017/?tls=true&tlsCertificateKeyFile=%s"+
		"&authMechanism=MONGODB-X509&authSource=$external", clientPEM)
	encoded, err := EncodeMongoURI(uri)
	if err != nil {
		t.Fatalf("encode URI: %v", err)
	}
	clientOps, err := buildMongoClientOptions(encoded, VarMongoConnectModeStandalone, true,
		ReadWriteConcernDefault, ReadWriteConcernDefault, caFile, nil)
	if err != nil {
		t.Fatalf("build client options: %v", err)
	}
	if clientOps.TLSConfig == nil {
		t.Fatal("TLS config is nil after applying root CA")
	}
	if len(clientOps.TLSConfig.Certificates) != 1 {
		t.Fatal("URI client certificate was discarded by the root CA config")
	}
	if clientOps.TLSConfig.VerifyConnection == nil || clientOps.TLSConfig.RootCAs == nil {
		t.Fatal("configured root CA was not applied")
	}
	if clientOps.Auth == nil {
		t.Fatal("URI auth credential was dropped")
	}
	if clientOps.Auth.AuthMechanism != "MONGODB-X509" || clientOps.Auth.AuthSource != "$external" {
		t.Fatalf("URI auth credential was modified: %+v", clientOps.Auth)
	}
}

func TestBuildMongoClientOptionsEmptyRootCALeavesURITLSConfigUntouched(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t, "config-ca", 1, nil)
	clientPEM := writeTestClientKeyPair(t, dir, "client.pem", ca, 20)

	uri := fmt.Sprintf("mongodb://127.0.0.1:27017/?tls=true&tlsCertificateKeyFile=%s", clientPEM)
	encoded, err := EncodeMongoURI(uri)
	if err != nil {
		t.Fatalf("encode URI: %v", err)
	}
	clientOps, err := buildMongoClientOptions(encoded, VarMongoConnectModeStandalone, true,
		ReadWriteConcernDefault, ReadWriteConcernDefault, "", nil)
	if err != nil {
		t.Fatalf("build client options: %v", err)
	}
	if clientOps.TLSConfig == nil || len(clientOps.TLSConfig.Certificates) != 1 {
		t.Fatal("empty root CA option must leave the URI TLS config untouched")
	}
	if clientOps.TLSConfig.VerifyConnection != nil {
		t.Fatal("empty root CA option must not install chain verification")
	}
}
