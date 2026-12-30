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
	utils "github.com/alibaba/MongoShake/v2/common"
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

func writeQuorumClientPair(t *testing.T) (string, string) {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "quorum-client-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caCert, err := x509.ParseCertificate(caDER)
	require.NoError(t, err)

	clientKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	clientTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(3),
		Subject:               pkix.Name{CommonName: "quorum-client"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	clientDER, err := x509.CreateCertificate(rand.Reader, clientTemplate, caCert, &clientKey.PublicKey, caKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(clientKey)
	require.NoError(t, err)
	certPath := filepath.Join(dir, "client.crt")
	keyPath := filepath.Join(dir, "client.key")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: clientDER}), 0600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0600))
	return certPath, keyPath
}

func TestBuildQuorumClientOptionsUsesInheritedCheckpointCertificate(t *testing.T) {
	origin := conf.Options
	defer func() { conf.Options = origin }()

	certPath, keyPath := writeQuorumClientPair(t)
	conf.Options = conf.Configuration{
		MongoUrls:              []string{"mongodb://source-a:27017/?replicaSet=rs"},
		MongoConnectMode:       utils.VarMongoConnectModePrimary,
		Tunnel:                 utils.VarTunnelDirect,
		CheckpointStorage:      utils.VarCheckpointStorageDatabase,
		CheckpointStorageUrl:   "mongodb://source-a:27017/?replicaSet=rs&appName=quorum",
		MongoSslClientCertFile: certPath,
		MongoSslClientKeyFile:  keyPath,
	}
	require.NoError(t, conf.Options.ValidateTLSClientConfig())
	opts, err := buildQuorumClientOptions("mongodb://source-a:27017/?replicaSet=rs")
	require.NoError(t, err)
	require.NotNil(t, opts.TLSConfig)
	require.Len(t, opts.TLSConfig.Certificates, 1)
}
