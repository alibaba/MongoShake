package utils

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"
)

func newTestServerCert(t *testing.T, ca *testCA, dnsName string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(30),
		Subject:               pkix.Name{CommonName: dnsName},
		DNSNames:              []string{dnsName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("create server certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal server key: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("load server key pair: %v", err)
	}
	return cert
}

func startTestTLSServer(t *testing.T, serverCert tls.Certificate) (string, <-chan bool) {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAnyClientCert,
	})
	if err != nil {
		t.Fatalf("listen TLS: %v", err)
	}
	sawClientCert := make(chan bool, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		tlsConn := conn.(*tls.Conn)
		if err := tlsConn.Handshake(); err != nil {
			sawClientCert <- false
			return
		}
		sawClientCert <- len(tlsConn.ConnectionState().PeerCertificates) > 0
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ln.Addr().String(), sawClientCert
}

func dialTestTLS(t *testing.T, addr, serverName string, cfg *tls.Config) error {
	t.Helper()
	clone := cfg.Clone()
	clone.ServerName = serverName
	conn, err := tls.Dial("tcp", addr, clone)
	if err != nil {
		return err
	}
	_ = conn.Close()
	return nil
}

func TestConfiguredClientCertificateHandshakeVerification(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t, "handshake-ca", 1, nil)
	caFile := writeTestCerts(t, dir, "ca.pem", ca.der)
	clientCert := loadTestClientCertificate(t, dir, ca)

	t.Run("configured CA keeps chain-only verification and sends client cert", func(t *testing.T) {
		serverCert := newTestServerCert(t, ca, "other-host.example.com")
		addr, saw := startTestTLSServer(t, serverCert)
		uri := fmt.Sprintf("mongodb://%s/?tls=false", addr)
		encoded, err := EncodeMongoURI(uri)
		if err != nil {
			t.Fatal(err)
		}
		ops, err := buildMongoClientOptions(encoded, VarMongoConnectModePrimary, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault,
			MongoTLSConfig{RootCAFile: caFile, ClientCertificate: clientCert}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := dialTestTLS(t, addr, "localhost", ops.TLSConfig); err != nil {
			t.Fatalf("chain-only verification should accept mismatched hostname: %v", err)
		}
		if !<-saw {
			t.Fatal("server did not receive the configured client certificate")
		}
	})

	t.Run("strict verification rejects mismatched SAN and accepts matching SAN", func(t *testing.T) {
		badCert := newTestServerCert(t, ca, "other-host.example.com")
		badAddr, _ := startTestTLSServer(t, badCert)
		uri := fmt.Sprintf("mongodb://%s/?tls=true&tlsCAFile=%s", badAddr, caFile)
		encoded, err := EncodeMongoURI(uri)
		if err != nil {
			t.Fatal(err)
		}
		ops, err := buildMongoClientOptions(encoded, VarMongoConnectModePrimary, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault,
			MongoTLSConfig{ClientCertificate: clientCert}, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = dialTestTLS(t, badAddr, "localhost", ops.TLSConfig)
		if err == nil {
			t.Fatal("expected hostname verification failure")
		}
		if !strings.Contains(err.Error(), "certificate") && !strings.Contains(err.Error(), "localhost") {
			t.Fatalf("expected hostname verification error, got %v", err)
		}

		goodCert := newTestServerCert(t, ca, "localhost")
		goodAddr, saw := startTestTLSServer(t, goodCert)
		goodURI := fmt.Sprintf("mongodb://%s/?tls=true&tlsCAFile=%s", goodAddr, caFile)
		goodEncoded, err := EncodeMongoURI(goodURI)
		if err != nil {
			t.Fatal(err)
		}
		goodOps, err := buildMongoClientOptions(goodEncoded, VarMongoConnectModePrimary, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault,
			MongoTLSConfig{ClientCertificate: clientCert}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := dialTestTLS(t, goodAddr, "localhost", goodOps.TLSConfig); err != nil {
			t.Fatalf("matching SAN should pass: %v", err)
		}
		if !<-saw {
			t.Fatal("server did not receive the configured client certificate")
		}
	})

	t.Run("inactive tlsInsecure becomes strict after enabling TLS for certificate", func(t *testing.T) {
		badCert := newTestServerCert(t, ca, "other-host.example.com")
		addr, _ := startTestTLSServer(t, badCert)
		uri := fmt.Sprintf("mongodb://%s/?tlsCAFile=%s&tls=false&tlsInsecure=true", addr, caFile)
		encoded, err := EncodeMongoURI(uri)
		if err != nil {
			t.Fatal(err)
		}
		ops, err := buildMongoClientOptions(encoded, VarMongoConnectModePrimary, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault,
			MongoTLSConfig{ClientCertificate: clientCert}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if ops.TLSConfig.InsecureSkipVerify {
			t.Fatal("inactive tlsInsecure must not survive enabling TLS")
		}
		if err := dialTestTLS(t, addr, "localhost", ops.TLSConfig); err == nil {
			t.Fatal("expected strict hostname verification failure")
		}
	})
}
