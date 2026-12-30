package conf

import (
	"crypto/tls"
	"encoding/pem"
	"fmt"
	"os"
	"strings"

	utils "github.com/alibaba/MongoShake/v2/common"
)

type tlsRoleState struct {
	clientCertificate *tls.Certificate
}

// SourceTLSConfig returns the TLS configuration used by source connections.
func (configuration *Configuration) SourceTLSConfig() utils.MongoTLSConfig {
	return utils.MongoTLSConfig{
		RootCAFile:        configuration.MongoSslRootCaFile,
		ClientCertificate: configuration.sourceTLSState.clientCertificate,
	}
}

// TunnelTLSConfig returns the TLS configuration used by the MongoDB direct
// tunnel target connections.
func (configuration *Configuration) TunnelTLSConfig() utils.MongoTLSConfig {
	return utils.MongoTLSConfig{
		RootCAFile:        configuration.TunnelMongoSslRootCaFile,
		ClientCertificate: configuration.tunnelTLSState.clientCertificate,
	}
}

// CheckpointTLSConfig returns the TLS configuration used by MongoDB checkpoint
// connections, probes and quorum sessions.
func (configuration *Configuration) CheckpointTLSConfig() utils.MongoTLSConfig {
	return utils.MongoTLSConfig{
		RootCAFile:        configuration.CheckpointStorageRootCAFile(),
		ClientCertificate: configuration.checkpointTLSState.clientCertificate,
	}
}

func (configuration *Configuration) effectiveCheckpointStorageURL() (string, bool) {
	if configuration.CheckpointStorageUrl != "" {
		return configuration.CheckpointStorageUrl, true
	}
	if len(configuration.MongoUrls) == 1 {
		return configuration.MongoUrls[0], true
	}
	if configuration.MongoSUrl != "" {
		return configuration.MongoSUrl, true
	}
	return "", false
}

// ValidateTLSClientConfig validates configured client certificate pairs and
// resolves the effective identity for each connection role. It must run before
// any network probe.
func (configuration *Configuration) ValidateTLSClientConfig() error {
	configuration.sourceTLSState = tlsRoleState{}
	configuration.tunnelTLSState = tlsRoleState{}
	configuration.checkpointTLSState = tlsRoleState{}

	sourceCert, sourcePairSet, err := loadConfiguredClientPair(
		"source", "mongo_ssl_client_cert_file", "mongo_ssl_client_key_file",
		configuration.MongoSslClientCertFile, configuration.MongoSslClientKeyFile)
	if err != nil {
		return err
	}
	if sourcePairSet {
		configuration.sourceTLSState.clientCertificate = sourceCert
	}

	if (configuration.TunnelMongoSslClientCertFile != "" || configuration.TunnelMongoSslClientKeyFile != "") &&
		configuration.Tunnel != utils.VarTunnelDirect {
		return fmt.Errorf("direct tunnel tunnel.mongo_ssl_client_cert_file/tunnel.mongo_ssl_client_key_file "+
			"can only be set when tunnel=%s", utils.VarTunnelDirect)
	}
	tunnelCert, tunnelPairSet, err := loadConfiguredClientPair(
		"direct tunnel", "tunnel.mongo_ssl_client_cert_file", "tunnel.mongo_ssl_client_key_file",
		configuration.TunnelMongoSslClientCertFile, configuration.TunnelMongoSslClientKeyFile)
	if err != nil {
		return err
	}
	if tunnelPairSet {
		configuration.tunnelTLSState.clientCertificate = tunnelCert
	}

	if (configuration.CheckpointStorageUrlMongoSslClientCertFile != "" ||
		configuration.CheckpointStorageUrlMongoSslClientKeyFile != "") &&
		configuration.CheckpointStorage != utils.VarCheckpointStorageDatabase {
		return fmt.Errorf("checkpoint.storage.url.mongo_ssl_client_cert_file/checkpoint.storage.url.mongo_ssl_client_key_file "+
			"can only be set when checkpoint.storage=%s", utils.VarCheckpointStorageDatabase)
	}
	checkpointCert, checkpointPairSet, err := loadConfiguredClientPair(
		"checkpoint", "checkpoint.storage.url.mongo_ssl_client_cert_file",
		"checkpoint.storage.url.mongo_ssl_client_key_file",
		configuration.CheckpointStorageUrlMongoSslClientCertFile,
		configuration.CheckpointStorageUrlMongoSslClientKeyFile)
	if err != nil {
		return err
	}

	if sourcePairSet {
		for _, source := range configuration.sourceRoleURLs() {
			if err := validateConfiguredIdentityURI(
				"source", "mongo_ssl_client_cert_file/mongo_ssl_client_key_file", source.label, source.url); err != nil {
				return err
			}
		}
	}

	if tunnelPairSet {
		for i, target := range configuration.TunnelAddress {
			if target == "" {
				continue
			}
			label := fmt.Sprintf("tunnel.address[%d]", i)
			if err := validateConfiguredIdentityURI(
				"direct tunnel", "tunnel.mongo_ssl_client_cert_file/tunnel.mongo_ssl_client_key_file",
				label, target); err != nil {
				return err
			}
		}
	}

	checkpointURL, checkpointURLSet := configuration.effectiveCheckpointStorageURL()
	if checkpointPairSet {
		if checkpointURLSet {
			if err := validateConfiguredIdentityURI(
				"checkpoint", "checkpoint.storage.url.mongo_ssl_client_cert_file/checkpoint.storage.url.mongo_ssl_client_key_file",
				"checkpoint.storage.url", checkpointURL); err != nil {
				return err
			}
		}
		configuration.checkpointTLSState.clientCertificate = checkpointCert
		return nil
	}

	if !checkpointURLSet || sourceCert == nil {
		return nil
	}
	declarations, err := utils.ScanMongoURIClientDeclarations(checkpointURL)
	if err != nil {
		return fmt.Errorf("checkpoint checkpoint.storage.url.mongo_ssl_client_cert_file/" +
			"checkpoint.storage.url.mongo_ssl_client_key_file: checkpoint.storage.url has invalid MongoDB URI options")
	}
	if declarations.ClientCertificate {
		// A client certificate declared in the checkpoint URI is authoritative;
		// never inherit the source identity on top of it.
		return nil
	}
	if configuration.CheckpointStorageUrlMongoSslRootCaFile != "" {
		// An explicit checkpoint CA configures the checkpoint TLS group and
		// blocks automatic inheritance of the source client identity.
		return nil
	}
	if !configuration.checkpointURLIsSource(checkpointURL) {
		return nil
	}
	if declarations.ClientKeyPassword {
		return fmt.Errorf("checkpoint.storage.url.mongo_ssl_client_cert_file/mongo_ssl_client_key_file cannot " +
			"inherit the source certificate while checkpoint.storage.url sets a client key password option; " +
			"configure the checkpoint certificate pair explicitly")
	}
	if err := configuration.validateCheckpointIdentityInheritance(checkpointURL); err != nil {
		return err
	}
	configuration.checkpointTLSState.clientCertificate = sourceCert
	return nil
}

type roleURI struct {
	label string
	url   string
}

func (configuration *Configuration) sourceRoleURLs() []roleURI {
	urls := make([]roleURI, 0, len(configuration.MongoUrls)+2)
	for i, url := range configuration.MongoUrls {
		if url != "" {
			urls = append(urls, roleURI{label: fmt.Sprintf("mongo_urls[%d]", i), url: url})
		}
	}
	if configuration.MongoSUrl != "" {
		urls = append(urls, roleURI{label: "mongo_s_url", url: configuration.MongoSUrl})
	}
	if configuration.MongoCsUrl != "" {
		urls = append(urls, roleURI{label: "mongo_cs_url", url: configuration.MongoCsUrl})
	}
	return urls
}

func validateConfiguredIdentityURI(role, configKeys, label, rawURL string) error {
	declarations, err := utils.ScanMongoURIClientDeclarations(rawURL)
	if err != nil {
		return fmt.Errorf("%s %s: %s has invalid MongoDB URI options", role, configKeys, label)
	}
	if declarations.ClientCertificate || declarations.ClientKeyPassword {
		return fmt.Errorf("%s %s conflicts with client certificate options in %s", role, configKeys, label)
	}
	if _, err := utils.InspectMongoURI(rawURL); err != nil {
		return fmt.Errorf("%s %s: %s has invalid MongoDB URI options: %s",
			role, configKeys, label, utils.MongoURIValidationReason(err))
	}
	return nil
}

func (configuration *Configuration) validateCheckpointIdentityInheritance(checkpointURL string) error {
	checkpointInfo, err := utils.InspectMongoURI(checkpointURL)
	if err != nil {
		return fmt.Errorf("checkpoint checkpoint.storage.url.mongo_ssl_client_cert_file/"+
			"checkpoint.storage.url.mongo_ssl_client_key_file: checkpoint.storage.url options cannot be verified: %s",
			utils.MongoURIValidationReason(err))
	}

	var candidates []roleURI
	if configuration.MongoSUrl != "" && sameMongoEndpoint(checkpointURL, configuration.MongoSUrl) {
		candidates = append(candidates, roleURI{label: "mongo_s_url", url: configuration.MongoSUrl})
	}
	for i, url := range configuration.MongoUrls {
		if url != "" && sameMongoEndpoint(checkpointURL, url) {
			candidates = append(candidates, roleURI{label: fmt.Sprintf("mongo_urls[%d]", i), url: url})
		}
	}

	lastReason := "no matching source URI"
	for _, source := range candidates {
		sourceInfo, err := utils.InspectMongoURI(source.url)
		if err != nil {
			lastReason = fmt.Sprintf("%s options cannot be verified", source.label)
			continue
		}
		if reason := configuration.clientIdentityInheritanceBlocked(checkpointInfo, sourceInfo); reason != "" {
			lastReason = fmt.Sprintf("%s: %s", source.label, reason)
			continue
		}
		return nil
	}
	return fmt.Errorf("checkpoint TLS identity inheritance rejected: %s; configure "+
		"checkpoint.storage.url.mongo_ssl_client_cert_file/checkpoint.storage.url.mongo_ssl_client_key_file "+
		"or provide the client certificate in checkpoint.storage.url", lastReason)
}

func (configuration *Configuration) clientIdentityInheritanceBlocked(checkpointInfo, sourceInfo *utils.MongoURIInfo) string {
	if !checkpointInfo.TCP || !sourceInfo.TCP {
		return "transport types differ or are not TCP"
	}
	sourceDirect := sourceInfo.DirectConnection || configuration.MongoConnectMode == utils.VarMongoConnectModeStandalone
	if sourceDirect != checkpointInfo.DirectConnection {
		return "direct connection topology differs"
	}
	if sourceInfo.ReplicaSet != checkpointInfo.ReplicaSet {
		return "replica set topology differs"
	}
	if sourceInfo.LoadBalanced != checkpointInfo.LoadBalanced {
		return "load-balanced topology differs"
	}

	if configuration.MongoSslRootCaFile != "" {
		// The configured source CA is also the effective checkpoint CA on the
		// same endpoint and keeps #1097's chain verification.
		return ""
	}
	if checkpointInfo.TLSInsecure || sourceInfo.TLSInsecure {
		return "URI TLS options disable server certificate verification"
	}
	if checkpointInfo.SSLCaFileSet != sourceInfo.SSLCaFileSet || checkpointInfo.SSLCaFile != sourceInfo.SSLCaFile {
		return "URI CA files differ"
	}
	return ""
}

func loadConfiguredClientPair(role, certKey, keyKey, certPath, keyPath string) (*tls.Certificate, bool, error) {
	if certPath == "" && keyPath == "" {
		return nil, false, nil
	}
	if certPath == "" || keyPath == "" {
		return nil, true, fmt.Errorf("%s: %s and %s must be set together", role, certKey, keyKey)
	}
	cert, reason := loadClientKeyPairNoLeak(certPath, keyPath)
	if reason != "" {
		return nil, true, fmt.Errorf("%s %s/%s: %s", role, certKey, keyKey, reason)
	}
	return cert, true, nil
}

func loadClientKeyPairNoLeak(certPath, keyPath string) (*tls.Certificate, string) {
	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		return nil, "certificate file is not readable"
	}
	keyPEM, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, "private key file is not readable"
	}
	if pemContainsEncryptedKey(keyPEM) {
		return nil, "private key is encrypted; configure an unencrypted PEM pair or use the URI options"
	}
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		msg := err.Error()
		switch {
		case strings.Contains(msg, "does not match"):
			return nil, "certificate and private key do not match"
		case strings.Contains(msg, "certificate") && (strings.Contains(msg, "PEM") || strings.Contains(msg, "no certificate")):
			return nil, "certificate PEM is invalid"
		case strings.Contains(msg, "private key") || strings.Contains(msg, "PEM"):
			return nil, "private key PEM is invalid"
		default:
			return nil, "invalid certificate or private key PEM"
		}
	}
	return &cert, ""
}

func pemContainsEncryptedKey(data []byte) bool {
	for len(data) > 0 {
		block, rest := pem.Decode(data)
		if block == nil {
			return false
		}
		data = rest
		if strings.Contains(strings.ToUpper(block.Type), "ENCRYPTED") {
			return true
		}
		for key, value := range block.Headers {
			if strings.EqualFold(key, "Proc-Type") && strings.Contains(strings.ToUpper(value), "ENCRYPTED") {
				return true
			}
		}
	}
	return false
}
