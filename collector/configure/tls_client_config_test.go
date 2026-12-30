package conf

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	utils "github.com/alibaba/MongoShake/v2/common"
)

type testClientPair struct {
	dir        string
	caPEM      string
	certPath   string
	keyPath    string
	combined   string
	otherCert  string
	otherKey   string
	encKeyPath string
}

func newTestClientPair(t *testing.T) testClientPair {
	t.Helper()
	dir := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caPEM := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPEM, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0600); err != nil {
		t.Fatalf("write CA: %v", err)
	}

	makeLeaf := func(serial int64) ([]byte, []byte) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("generate client key: %v", err)
		}
		tmpl := &x509.Certificate{
			SerialNumber:          big.NewInt(serial),
			Subject:               pkix.Name{CommonName: "test-client"},
			NotBefore:             time.Now().Add(-time.Hour),
			NotAfter:              time.Now().Add(24 * time.Hour),
			KeyUsage:              x509.KeyUsageDigitalSignature,
			ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			BasicConstraintsValid: true,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatalf("create client cert: %v", err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatalf("marshal client key: %v", err)
		}
		return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
			pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	}

	certPEM, keyPEM := makeLeaf(10)
	otherCertPEM, otherKeyPEM := makeLeaf(11)
	write := func(name string, data []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
		return path
	}
	combined := write("client-combined.pem", append(append([]byte{}, certPEM...), keyPEM...))
	encKey := write("client-encrypted.pem", pem.EncodeToMemory(&pem.Block{
		Type:  "ENCRYPTED PRIVATE KEY",
		Bytes: []byte("not a real encrypted key"),
	}))

	return testClientPair{
		dir:        dir,
		caPEM:      caPEM,
		certPath:   write("client.crt", certPEM),
		keyPath:    write("client.key", keyPEM),
		combined:   combined,
		otherCert:  write("other.crt", otherCertPEM),
		otherKey:   write("other.key", otherKeyPEM),
		encKeyPath: encKey,
	}
}

func baseTLSConfig() Configuration {
	return Configuration{
		MongoUrls:         []string{"mongodb://source-a:27017/?replicaSet=rs"},
		MongoConnectMode:  utils.VarMongoConnectModePrimary,
		Tunnel:            utils.VarTunnelDirect,
		TunnelAddress:     []string{"mongodb://target-a:27017/"},
		CheckpointStorage: utils.VarCheckpointStorageDatabase,
	}
}

func TestValidateTLSClientConfigPairs(t *testing.T) {
	pair := newTestClientPair(t)

	t.Run("source pair only one file", func(t *testing.T) {
		cfg := baseTLSConfig()
		cfg.MongoSslClientCertFile = pair.certPath
		err := cfg.ValidateTLSClientConfig()
		if err == nil || !strings.Contains(err.Error(), "mongo_ssl_client_cert_file") {
			t.Fatalf("expected pair error, got %v", err)
		}
	})

	t.Run("unreadable file does not leak path", func(t *testing.T) {
		cfg := baseTLSConfig()
		missing := filepath.Join(pair.dir, "secret-missing.pem")
		cfg.MongoSslClientCertFile = missing
		cfg.MongoSslClientKeyFile = pair.keyPath
		err := cfg.ValidateTLSClientConfig()
		if err == nil {
			t.Fatal("expected unreadable error")
		}
		if strings.Contains(err.Error(), missing) || strings.Contains(err.Error(), "secret-missing") {
			t.Fatalf("error leaked configured path: %v", err)
		}
	})

	t.Run("invalid pem", func(t *testing.T) {
		bad := filepath.Join(pair.dir, "bad.pem")
		if err := os.WriteFile(bad, []byte("not pem"), 0600); err != nil {
			t.Fatal(err)
		}
		cfg := baseTLSConfig()
		cfg.MongoSslClientCertFile = bad
		cfg.MongoSslClientKeyFile = pair.keyPath
		if err := cfg.ValidateTLSClientConfig(); err == nil {
			t.Fatal("expected invalid PEM error")
		}
	})

	t.Run("mismatched pair", func(t *testing.T) {
		cfg := baseTLSConfig()
		cfg.MongoSslClientCertFile = pair.certPath
		cfg.MongoSslClientKeyFile = pair.otherKey
		err := cfg.ValidateTLSClientConfig()
		if err == nil || !strings.Contains(err.Error(), "do not match") {
			t.Fatalf("expected mismatch error, got %v", err)
		}
	})

	t.Run("encrypted private key", func(t *testing.T) {
		cfg := baseTLSConfig()
		cfg.MongoSslClientCertFile = pair.certPath
		cfg.MongoSslClientKeyFile = pair.encKeyPath
		err := cfg.ValidateTLSClientConfig()
		if err == nil || !strings.Contains(err.Error(), "encrypted") {
			t.Fatalf("expected encrypted key error, got %v", err)
		}
	})

	t.Run("combined PEM same path", func(t *testing.T) {
		cfg := baseTLSConfig()
		cfg.MongoSslClientCertFile = pair.combined
		cfg.MongoSslClientKeyFile = pair.combined
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("combined PEM should be accepted: %v", err)
		}
		if cfg.SourceTLSConfig().ClientCertificate == nil {
			t.Fatal("source client certificate not loaded")
		}
	})

	t.Run("tunnel and checkpoint role validation", func(t *testing.T) {
		cfg := baseTLSConfig()
		cfg.Tunnel = utils.VarTunnelKafka
		cfg.TunnelMongoSslClientCertFile = pair.certPath
		cfg.TunnelMongoSslClientKeyFile = pair.keyPath
		if err := cfg.ValidateTLSClientConfig(); err == nil {
			t.Fatal("expected tunnel role error")
		}

		cfg = baseTLSConfig()
		cfg.CheckpointStorage = utils.VarCheckpointStorageApi
		cfg.CheckpointStorageUrlMongoSslClientCertFile = pair.certPath
		cfg.CheckpointStorageUrlMongoSslClientKeyFile = pair.keyPath
		if err := cfg.ValidateTLSClientConfig(); err == nil {
			t.Fatal("expected checkpoint role error")
		}
	})
}

func TestValidateTLSClientConfigURIConflicts(t *testing.T) {
	pair := newTestClientPair(t)
	cases := []struct {
		name string
		cfg  Configuration
		want string
	}{
		{
			name: "source URI merged certificate",
			cfg: func() Configuration {
				c := baseTLSConfig()
				c.MongoUrls = []string{"mongodb://source-a:27017/?tlsCertificateKeyFile=/missing.pem"}
				return c
			}(),
			want: "mongo_urls[0]",
		},
		{
			name: "source URI empty separate declaration",
			cfg: func() Configuration {
				c := baseTLSConfig()
				c.MongoUrls = []string{"mongodb://source-a:27017/?tls=false&tlsCertificateFile="}
				return c
			}(),
			want: "mongo_urls[0]",
		},
		{
			name: "source URI key password on config server",
			cfg: func() Configuration {
				c := baseTLSConfig()
				c.MongoCsUrl = "mongodb://cs-a:27017/?sslClientCertificateKeyPassword=secret"
				return c
			}(),
			want: "mongo_cs_url",
		},
		{
			name: "direct tunnel target URI certificate",
			cfg: func() Configuration {
				c := baseTLSConfig()
				c.TunnelAddress = []string{"mongodb://target-a:27017/?tlsCertificateKeyFile=/missing.pem"}
				return c
			}(),
			want: "tunnel.address[0]",
		},
		{
			name: "checkpoint URI key password with explicit pair",
			cfg: func() Configuration {
				c := baseTLSConfig()
				c.CheckpointStorageUrl = "mongodb://checkpoint-a:27017/?tlsCertificateKeyFilePassword=secret"
				return c
			}(),
			want: "checkpoint.storage.url",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.cfg
			switch tc.want {
			case "tunnel.address[0]":
				cfg.TunnelMongoSslClientCertFile = pair.certPath
				cfg.TunnelMongoSslClientKeyFile = pair.keyPath
			case "checkpoint.storage.url":
				cfg.CheckpointStorageUrlMongoSslClientCertFile = pair.certPath
				cfg.CheckpointStorageUrlMongoSslClientKeyFile = pair.keyPath
			default:
				cfg.MongoSslClientCertFile = pair.certPath
				cfg.MongoSslClientKeyFile = pair.keyPath
			}
			err := cfg.ValidateTLSClientConfig()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected conflict naming %q, got %v", tc.want, err)
			}
		})
	}

	t.Run("invalid option value does not leak secret", func(t *testing.T) {
		cfg := baseTLSConfig()
		cfg.MongoUrls = []string{"mongodb://source-a:27017/?appName=SUPERSECRET%zz"}
		cfg.MongoSslClientCertFile = pair.certPath
		cfg.MongoSslClientKeyFile = pair.keyPath
		err := cfg.ValidateTLSClientConfig()
		if err == nil {
			t.Fatal("expected invalid URI option error")
		}
		if strings.Contains(err.Error(), "SUPERSECRET") {
			t.Fatalf("validation error leaked secret option value: %v", err)
		}
	})

	t.Run("invalid TLS switch combination with configured certificate", func(t *testing.T) {
		cfg := baseTLSConfig()
		cfg.MongoUrls = []string{"mongodb://source-a:27017/?tls=true&ssl=false"}
		cfg.MongoSslClientCertFile = pair.certPath
		cfg.MongoSslClientKeyFile = pair.keyPath
		if err := cfg.ValidateTLSClientConfig(); err == nil {
			t.Fatal("expected URI TLS validation error")
		}
	})
}

func TestValidateTLSClientConfigCheckpointIdentitySelection(t *testing.T) {
	pair := newTestClientPair(t)
	withSourcePair := func() Configuration {
		c := baseTLSConfig()
		c.MongoSslClientCertFile = pair.certPath
		c.MongoSslClientKeyFile = pair.keyPath
		return c
	}

	t.Run("default checkpoint URL fallback inherits source pair", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.CheckpointStorageUrl = ""
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate == nil {
			t.Fatal("default checkpoint fallback must inherit the source certificate")
		}
	})

	t.Run("unix socket transport blocks inheritance", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoUrls = []string{"mongodb://%2Ftmp%2Fmongoshake-source.sock/"}
		cfg.CheckpointStorageUrl = "mongodb://%2Ftmp%2Fmongoshake-source.sock/"
		if err := cfg.ValidateTLSClientConfig(); err == nil || !strings.Contains(err.Error(), "transport types") {
			t.Fatalf("expected transport rejection, got %v", err)
		}
	})

	t.Run("dot sock versus same name with port blocks inheritance", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoUrls = []string{"mongodb://fixture.sock/"}
		cfg.CheckpointStorageUrl = "mongodb://fixture.sock:27017/"
		if err := cfg.ValidateTLSClientConfig(); err == nil || !strings.Contains(err.Error(), "transport types") {
			t.Fatalf("expected driver transport rejection, got %v", err)
		}
	})

	t.Run("empty tlsCAFile differs from omitted URI CA", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoUrls = []string{"mongodb://source-a:27017/?tls=true"}
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?tls=true&tlsCAFile="
		if err := cfg.ValidateTLSClientConfig(); err == nil || !strings.Contains(err.Error(), "URI CA files differ") {
			t.Fatalf("expected URI CA mismatch rejection, got %v", err)
		}
	})

	t.Run("mongo_s_url is a checkpoint source candidate", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoUrls = []string{"mongodb://source-a:27017/"}
		cfg.MongoSUrl = "mongodb://mongos-a:27017/"
		cfg.CheckpointStorageUrl = "mongodb://mongos-a:27017/?appName=ckpt"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate == nil {
			t.Fatal("checkpoint should inherit through mongo_s_url endpoint")
		}
	})

	t.Run("mongo_cs_url is not a checkpoint source candidate", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoUrls = []string{"mongodb://source-a:27017/"}
		cfg.MongoCsUrl = "mongodb://cs-a:27017/"
		cfg.CheckpointStorageUrl = "mongodb://cs-a:27017/"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate != nil {
			t.Fatal("mongo_cs_url must not make checkpoint inherit source certificate")
		}
	})

	t.Run("partial seed overlap or different port does not inherit", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoUrls = []string{"mongodb://source-a:27017,source-b:27017/?replicaSet=rs"}
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?replicaSet=rs"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate partial seed: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate != nil {
			t.Fatal("partial seed overlap must not inherit")
		}
		cfg.CheckpointStorageUrl = "mongodb://source-a:27018,source-b:27017/?replicaSet=rs"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate different port: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate != nil {
			t.Fatal("different port must not inherit")
		}
	})

	t.Run("independent endpoint with key password only does not error or inherit", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.CheckpointStorageUrl = "mongodb://checkpoint-b:27017/?tlsCertificateKeyFilePassword=secret"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate != nil {
			t.Fatal("independent endpoint with key password must not inherit")
		}
	})

	t.Run("seed order credentials and database differences still inherit", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoUrls = []string{"mongodb://u1:p1@source-a:27017,source-b:27017/?replicaSet=rs"}
		cfg.CheckpointStorageUrl = "mongodb://u2:p2@source-b:27017,source-a:27017/otherdb?replicaSet=rs&appName=ckpt"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate == nil {
			t.Fatal("expected inherited certificate across reordered seeds and credentials")
		}
	})

	t.Run("API mode fallback probe inherits source pair", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.CheckpointStorage = utils.VarCheckpointStorageApi
		cfg.CheckpointStorageUrl = ""
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate == nil {
			t.Fatal("API mode source fallback probe must inherit the source certificate")
		}
	})

	t.Run("same source with extra appName inherits source pair", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?replicaSet=rs&appName=ckpt"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate == nil {
			t.Fatal("expected inherited checkpoint client certificate")
		}
		if cfg.CheckpointTLSConfig().ClientCertificate != cfg.SourceTLSConfig().ClientCertificate {
			t.Fatal("checkpoint should inherit the loaded source certificate")
		}
	})

	t.Run("checkpoint URI certificate wins without inheriting", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?replicaSet=rs&tlsCertificateKeyFile=/missing.pem"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate != nil {
			t.Fatal("URI identity must not be combined with inherited source certificate")
		}
	})

	t.Run("checkpoint URI disabled certificate declaration blocks inheritance without reading file", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?replicaSet=rs&tlsCertificateKeyFile=/missing.pem&tls=false"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate != nil {
			t.Fatal("URI identity declaration must block inheritance even when URI TLS is disabled")
		}
	})

	t.Run("explicit checkpoint CA blocks inheritance", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?replicaSet=rs"
		cfg.CheckpointStorageUrlMongoSslRootCaFile = "/ca/checkpoint.pem"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate != nil {
			t.Fatal("explicit checkpoint CA must block source certificate inheritance")
		}
	})

	t.Run("checkpoint key password only blocks inheritance", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?replicaSet=rs&tlsCertificateKeyFilePassword=secret"
		if err := cfg.ValidateTLSClientConfig(); err == nil {
			t.Fatal("expected inheritance error with checkpoint key password")
		}
	})

	t.Run("independent checkpoint does not inherit", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.CheckpointStorageUrl = "mongodb://checkpoint-b:27017/?replicaSet=rs"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate != nil {
			t.Fatal("independent checkpoint must not inherit source certificate")
		}
	})

	t.Run("topology mismatch blocks inheritance", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoUrls = []string{"mongodb://source-a:27017/"}
		cfg.MongoConnectMode = utils.VarMongoConnectModeStandalone
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?appName=ckpt"
		if err := cfg.ValidateTLSClientConfig(); err == nil || !strings.Contains(err.Error(), "direct connection topology") {
			t.Fatalf("expected topology rejection, got %v", err)
		}
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?directConnection=true&appName=ckpt"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("matching direct topology should inherit: %v", err)
		}
	})

	t.Run("URI CA mismatch blocks inheritance", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoUrls = []string{"mongodb://source-a:27017/?tls=true&tlsCAFile=/ca/source.pem"}
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?tls=true&tlsCAFile=/ca/checkpoint.pem"
		if err := cfg.ValidateTLSClientConfig(); err == nil || !strings.Contains(err.Error(), "URI CA files differ") {
			t.Fatalf("expected URI CA mismatch rejection, got %v", err)
		}
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?tls=true&tlsCAFile=/ca/source.pem&appName=ckpt"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("matching URI CA should inherit: %v", err)
		}
	})

	t.Run("URI CA option stays selected when TLS is disabled and rewritten", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoUrls = []string{"mongodb://source-a:27017/?tlsCAFile=/ca/source.pem&tls=false"}
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?tlsCAFile=/ca/checkpoint.pem&tls=false"
		if err := cfg.ValidateTLSClientConfig(); err == nil || !strings.Contains(err.Error(), "URI CA files differ") {
			t.Fatalf("expected URI CA mismatch rejection, got %v", err)
		}
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?tlsCAFile=/ca/source.pem&tls=false&appName=ckpt"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("matching URI CA should inherit: %v", err)
		}
	})

	t.Run("effective insecure verification blocks inheritance", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoUrls = []string{"mongodb://source-a:27017/?tls=true&tlsInsecure=true"}
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?tls=true"
		if err := cfg.ValidateTLSClientConfig(); err == nil || !strings.Contains(err.Error(), "disable server certificate verification") {
			t.Fatalf("expected insecure verification rejection, got %v", err)
		}
	})

	t.Run("inactive insecure verification still inherits", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoUrls = []string{"mongodb://source-a:27017/?tlsInsecure=true"}
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?appName=ckpt"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("inactive insecure option should not block inheritance: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate == nil {
			t.Fatal("expected inherited checkpoint certificate")
		}
	})

	t.Run("configured source CA overrides URI CA comparison", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.MongoSslRootCaFile = pair.caPEM
		cfg.MongoUrls = []string{"mongodb://source-a:27017/?tls=true&tlsCAFile=/ca/source.pem"}
		cfg.CheckpointStorageUrl = "mongodb://source-a:27017/?tls=true&tlsCAFile=/ca/checkpoint.pem"
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("configured CA should govern verification: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate == nil {
			t.Fatal("expected inherited checkpoint certificate")
		}
	})

	t.Run("explicit checkpoint pair wins", func(t *testing.T) {
		cfg := withSourcePair()
		cfg.CheckpointStorageUrl = "mongodb://checkpoint-b:27017/"
		cfg.CheckpointStorageUrlMongoSslClientCertFile = pair.certPath
		cfg.CheckpointStorageUrlMongoSslClientKeyFile = pair.keyPath
		if err := cfg.ValidateTLSClientConfig(); err != nil {
			t.Fatalf("validate: %v", err)
		}
		if cfg.CheckpointTLSConfig().ClientCertificate == nil {
			t.Fatal("expected explicit checkpoint certificate")
		}
	})
}

func TestGetSafeOptionsMasksClientCertificatePaths(t *testing.T) {
	origin := Options
	defer func() { Options = origin }()

	Options = DefaultConfiguration()
	Options.MongoSslClientCertFile = "/secret/source-client.crt"
	Options.MongoSslClientKeyFile = "/secret/source-client.key"
	Options.TunnelMongoSslClientCertFile = "/secret/tunnel-client.crt"
	Options.TunnelMongoSslClientKeyFile = "/secret/tunnel-client.key"
	Options.CheckpointStorageUrlMongoSslClientCertFile = "/secret/checkpoint-client.crt"
	Options.CheckpointStorageUrlMongoSslClientKeyFile = "/secret/checkpoint-client.key"

	safe := GetSafeOptions()
	if safe.MongoSslClientCertFile != "***" || safe.MongoSslClientKeyFile != "***" ||
		safe.TunnelMongoSslClientCertFile != "***" || safe.TunnelMongoSslClientKeyFile != "***" ||
		safe.CheckpointStorageUrlMongoSslClientCertFile != "***" || safe.CheckpointStorageUrlMongoSslClientKeyFile != "***" {
		t.Fatalf("configured client certificate paths were not masked: %+v", safe)
	}
	if Options.MongoSslClientCertFile != "/secret/source-client.crt" {
		t.Fatal("runtime configuration must keep the original path")
	}
	Options.MongoSslClientCertFile = ""
	safe = GetSafeOptions()
	if safe.MongoSslClientCertFile != "" {
		t.Fatal("unset client certificate paths must stay empty")
	}
}
