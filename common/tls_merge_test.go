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
	"strings"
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
		ReadWriteConcernDefault, ReadWriteConcernDefault, MongoTLSConfig{RootCAFile: caFile}, nil)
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
		ReadWriteConcernDefault, ReadWriteConcernDefault, MongoTLSConfig{}, nil)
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

func loadTestClientCertificate(t *testing.T, dir string, ca *testCA) *tls.Certificate {
	t.Helper()
	clientPEM := writeTestClientKeyPair(t, dir, "client.pem", ca, 21)
	cert, err := tls.LoadX509KeyPair(clientPEM, clientPEM)
	if err != nil {
		t.Fatalf("load test client certificate: %v", err)
	}
	return &cert
}

func TestBuildMongoClientOptionsConfiguredClientCertificate(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t, "config-ca", 1, nil)
	caFile := writeTestCerts(t, dir, "ca.pem", ca.der)
	clientCert := loadTestClientCertificate(t, dir, ca)

	t.Run("enables TLS without tls option and uses strict verification", func(t *testing.T) {
		uri := "mongodb://127.0.0.1:27017/?z=1&appName=src&z=2"
		encoded, err := EncodeMongoURI(uri)
		if err != nil {
			t.Fatalf("encode URI: %v", err)
		}
		working, originalTLS, err := PrepareMongoTLS(encoded, MongoTLSConfig{ClientCertificate: clientCert})
		if err != nil {
			t.Fatalf("prepare TLS: %v", err)
		}
		if originalTLS {
			t.Fatal("original URI did not enable TLS")
		}
		if working != "mongodb://127.0.0.1:27017/?z=1&appName=src&z=2&tls=true" {
			t.Fatalf("unexpected rewritten URI: %s", working)
		}
		clientOps, err := buildMongoClientOptions(encoded, VarMongoConnectModePrimary, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault,
			MongoTLSConfig{ClientCertificate: clientCert}, nil)
		if err != nil {
			t.Fatalf("build client options: %v", err)
		}
		if clientOps.TLSConfig == nil || len(clientOps.TLSConfig.Certificates) != 1 {
			t.Fatal("configured client certificate was not attached")
		}
		if clientOps.TLSConfig.InsecureSkipVerify || clientOps.TLSConfig.VerifyConnection != nil {
			t.Fatal("configured certificate must enable strict verification when the URI had no TLS")
		}
	})

	t.Run("inactive tlsInsecure does not start skipping verification", func(t *testing.T) {
		uri := "mongodb://127.0.0.1:27017/?tlsInsecure=true&tls=false&appName=src"
		encoded, err := EncodeMongoURI(uri)
		if err != nil {
			t.Fatalf("encode URI: %v", err)
		}
		clientOps, err := buildMongoClientOptions(encoded, VarMongoConnectModePrimary, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault,
			MongoTLSConfig{ClientCertificate: clientCert}, nil)
		if err != nil {
			t.Fatalf("build client options: %v", err)
		}
		if clientOps.TLSConfig == nil || len(clientOps.TLSConfig.Certificates) != 1 {
			t.Fatal("configured client certificate was not attached")
		}
		if clientOps.TLSConfig.InsecureSkipVerify {
			t.Fatal("inactive tlsInsecure must not take effect after enabling TLS for the certificate")
		}
	})

	t.Run("active URI insecure setting is preserved", func(t *testing.T) {
		uri := "mongodb://127.0.0.1:27017/?tls=true&tlsInsecure=true"
		encoded, err := EncodeMongoURI(uri)
		if err != nil {
			t.Fatalf("encode URI: %v", err)
		}
		clientOps, err := buildMongoClientOptions(encoded, VarMongoConnectModePrimary, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault,
			MongoTLSConfig{ClientCertificate: clientCert}, nil)
		if err != nil {
			t.Fatalf("build client options: %v", err)
		}
		if clientOps.TLSConfig == nil || !clientOps.TLSConfig.InsecureSkipVerify {
			t.Fatal("effective URI verification setting must be preserved when TLS was already enabled")
		}
		if len(clientOps.TLSConfig.Certificates) != 1 {
			t.Fatal("configured client certificate was not attached")
		}
	})

	t.Run("effective configured CA does not force reading disabled URI CA", func(t *testing.T) {
		uri := "mongodb://127.0.0.1:27017/?tlsCAFile=/nonexistent/ca.pem&tls=false"
		encoded, err := EncodeMongoURI(uri)
		if err != nil {
			t.Fatalf("encode URI: %v", err)
		}
		clientOps, err := buildMongoClientOptions(encoded, VarMongoConnectModePrimary, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault,
			MongoTLSConfig{RootCAFile: caFile, ClientCertificate: clientCert}, nil)
		if err != nil {
			t.Fatalf("build client options with configured CA: %v", err)
		}
		if clientOps.TLSConfig == nil || clientOps.TLSConfig.VerifyConnection == nil || len(clientOps.TLSConfig.Certificates) != 1 {
			t.Fatal("configured CA and client certificate were not both applied")
		}
	})

	t.Run("URI certificate declaration conflicts even when empty or disabled", func(t *testing.T) {
		for _, uri := range []string{
			"mongodb://127.0.0.1:27017/?tlsCertificateKeyFile=/missing.pem",
			"mongodb://127.0.0.1:27017/?tls=false&tlsCertificateFile=",
			"mongodb://127.0.0.1:27017/?tlsCertificateKeyFilePassword=secret",
			"mongodb://127.0.0.1:27017/?sslClientCertificateKeyFile=/missing.pem",
		} {
			encoded, err := EncodeMongoURI(uri)
			if err != nil {
				t.Fatalf("encode URI %q: %v", uri, err)
			}
			if _, _, err := PrepareMongoTLS(encoded, MongoTLSConfig{ClientCertificate: clientCert}); err == nil {
				t.Fatalf("expected conflict error for %q", uri)
			}
		}
	})

	t.Run("invalid option value error does not leak secret", func(t *testing.T) {
		encoded, err := EncodeMongoURI("mongodb://127.0.0.1:27017/?appName=SUPERSECRET%zz")
		if err != nil {
			t.Fatalf("encode URI: %v", err)
		}
		_, _, err = PrepareMongoTLS(encoded, MongoTLSConfig{ClientCertificate: clientCert})
		if err == nil {
			t.Fatal("expected invalid URI option error")
		}
		if strings.Contains(err.Error(), "SUPERSECRET") {
			t.Fatalf("prepare error leaked secret option value: %v", err)
		}
	})

	t.Run("conflicting tls and ssl switches are rejected", func(t *testing.T) {
		encoded, err := EncodeMongoURI("mongodb://127.0.0.1:27017/?tls=true&ssl=false")
		if err != nil {
			t.Fatalf("encode URI: %v", err)
		}
		if _, _, err := PrepareMongoTLS(encoded, MongoTLSConfig{ClientCertificate: clientCert}); err == nil {
			t.Fatal("expected conflicting tls/ssl validation error")
		}
	})
}
