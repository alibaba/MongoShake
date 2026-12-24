package quorum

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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
)

func writeQuorumTestCA(t *testing.T) string {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "quorum-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)

	path := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600))
	return path
}

func TestBuildQuorumClientOptionsUsesCheckpointCA(t *testing.T) {
	origin := conf.Options
	defer func() { conf.Options = origin }()

	checkpointCA := writeQuorumTestCA(t)
	conf.Options = conf.Configuration{
		MongoUrls:                              []string{"mongodb://source-a"},
		CheckpointStorageUrl:                   "mongodb://checkpoint-b",
		MongoSslRootCaFile:                     filepath.Join(t.TempDir(), "missing-source-ca.pem"),
		CheckpointStorageUrlMongoSslRootCaFile: checkpointCA,
	}

	opts, err := buildQuorumClientOptions("mongodb://127.0.0.1:27017/?directConnection=true")
	require.NoError(t, err)
	require.NotNil(t, opts.TLSConfig)
	require.NotNil(t, opts.TLSConfig.RootCAs)
	require.NotNil(t, opts.TLSConfig.VerifyConnection)
}

func TestBuildQuorumClientOptionsFallbackUsesSourceCA(t *testing.T) {
	origin := conf.Options
	defer func() { conf.Options = origin }()

	sourceCA := writeQuorumTestCA(t)
	conf.Options = conf.Configuration{
		MongoUrls:                              []string{"mongodb://source-a"},
		CheckpointStorageUrl:                   "mongodb://source-a",
		MongoSslRootCaFile:                     sourceCA,
		CheckpointStorageUrlMongoSslRootCaFile: "",
	}

	opts, err := buildQuorumClientOptions("mongodb://127.0.0.1:27017/?directConnection=true")
	require.NoError(t, err)
	require.NotNil(t, opts.TLSConfig)
	require.NotNil(t, opts.TLSConfig.RootCAs)
	require.NotNil(t, opts.TLSConfig.VerifyConnection)
}
