package main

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

func TestSanitizeOptionsValidatesClientCertBeforeProbing(t *testing.T) {
	origin := conf.Options
	defer func() { conf.Options = origin }()

	conf.Options = conf.Configuration{
		Id:                     "tls-validate",
		MongoUrls:              []string{"mongodb://127.0.0.1:1/?directConnection=true"},
		SyncMode:               utils.VarSyncModeAll,
		MongoConnectMode:       utils.VarMongoConnectModePrimary,
		Tunnel:                 utils.VarTunnelDirect,
		TunnelAddress:          []string{"mongodb://127.0.0.1:1/"},
		CheckpointStorage:      utils.VarCheckpointStorageDatabase,
		FullSyncExecutorDebug:  true,
		MongoSslClientCertFile: "/secret/missing-client.pem",
	}
	err := SanitizeOptions()
	require.Error(t, err)
	require.Contains(t, err.Error(), "mongo_ssl_client_cert_file")
	require.NotContains(t, err.Error(), "/secret/missing-client.pem")
}

func writeCmdTestClientPair(t *testing.T) (string, string) {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "cmd-test-ca"},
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

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: "cmd-test-client"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, caCert, &key.PublicKey, caKey)
	require.NoError(t, err)
	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)
	certPath := filepath.Join(dir, "client.crt")
	keyPath := filepath.Join(dir, "client.key")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600))
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0600))
	return certPath, keyPath
}

func TestSanitizeOptionsDebugStillRejectsURICertificateConflict(t *testing.T) {
	origin := conf.Options
	defer func() { conf.Options = origin }()

	certPath, keyPath := writeCmdTestClientPair(t)
	conf.Options = conf.Configuration{
		Id:                     "tls-conflict",
		MongoUrls:              []string{"mongodb://127.0.0.1:1/?tlsCertificateKeyFile=/missing.pem"},
		SyncMode:               utils.VarSyncModeAll,
		MongoConnectMode:       utils.VarMongoConnectModePrimary,
		Tunnel:                 utils.VarTunnelDirect,
		TunnelAddress:          []string{"mongodb://127.0.0.1:1/"},
		CheckpointStorage:      utils.VarCheckpointStorageDatabase,
		FullSyncExecutorDebug:  true,
		IncrSyncExecutorDebug:  true,
		MongoSslClientCertFile: certPath,
		MongoSslClientKeyFile:  keyPath,
	}
	err := SanitizeOptions()
	require.Error(t, err)
	require.Contains(t, err.Error(), "mongo_ssl_client_cert_file")
	require.NotContains(t, err.Error(), "/missing.pem")
}

func TestDocumentDBRetryWritesRewriteKeepsCheckpointTLSIdentity(t *testing.T) {
	origin := conf.Options
	defer func() { conf.Options = origin }()

	certPath, keyPath := writeCmdTestClientPair(t)
	conf.Options = conf.Configuration{
		Id:                           "tls-documentdb-role",
		MongoUrls:                    []string{"mongodb://source-a:27017/?replicaSet=rs"},
		MongoConnectMode:             utils.VarMongoConnectModePrimary,
		Tunnel:                       utils.VarTunnelDirect,
		TunnelAddress:                []string{"mongodb://target-a:27017/"},
		CheckpointStorage:            utils.VarCheckpointStorageDatabase,
		CheckpointStorageUrl:         "mongodb://source-a:27017/?replicaSet=rs&appName=ckpt",
		SpecialTargetDBFlag:          utils.VarSpecialTargetDBFlagDocumentDB,
		MongoSslClientCertFile:       certPath,
		MongoSslClientKeyFile:        keyPath,
		TunnelMongoSslClientCertFile: certPath,
		TunnelMongoSslClientKeyFile:  keyPath,
	}
	require.NoError(t, conf.Options.ValidateTLSClientConfig())
	checkpointCert := conf.Options.CheckpointTLSConfig().ClientCertificate
	tunnelCert := conf.Options.TunnelTLSConfig().ClientCertificate
	require.NotNil(t, checkpointCert)
	require.NotNil(t, tunnelCert)

	disableDocumentDBRetryWrites()
	require.Contains(t, conf.Options.CheckpointStorageUrl, "retryWrites=false")
	require.Equal(t, checkpointCert, conf.Options.CheckpointTLSConfig().ClientCertificate)
	require.Equal(t, tunnelCert, conf.Options.TunnelTLSConfig().ClientCertificate)
}
