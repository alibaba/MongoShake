package utils

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io/ioutil"

	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"
)

// MongoTLSConfig carries the configured TLS identity and CA bundle for one
// connection role. ClientCertificate is loaded once during startup validation.
type MongoTLSConfig struct {
	RootCAFile        string
	ClientCertificate *tls.Certificate
}

// PrepareMongoTLS inspects the encoded URI for a configured client identity and,
// when the URI has no TLS option and no configured CA will enable TLS, rewrites
// only the TLS switch tokens so ApplyURI builds the driver TLS config.
func PrepareMongoTLS(encodedURL string, tlsConfig MongoTLSConfig) (string, bool, error) {
	if tlsConfig.ClientCertificate == nil {
		return encodedURL, false, nil
	}
	declarations, err := scanEncodedClientDeclarations(encodedURL)
	if err != nil {
		return "", false, err
	}
	if declarations.ClientCertificate || declarations.ClientKeyPassword {
		return "", false, fmt.Errorf("configured client certificate conflicts with client certificate options in the MongoDB URI")
	}
	cs, err := connstring.ParseAndValidate(encodedURL)
	if err != nil {
		return "", false, fmt.Errorf("invalid MongoDB URI options: %s", MongoURIValidationReason(err))
	}
	originalTLSEnabled := cs.SSL
	if !originalTLSEnabled && tlsConfig.RootCAFile == "" {
		rewritten, err := enableTLSInMongoURI(encodedURL)
		if err != nil {
			return "", false, err
		}
		return rewritten, originalTLSEnabled, nil
	}
	return encodedURL, originalTLSEnabled, nil
}

// ApplyMongoTLS installs the configured CA and client certificate onto clientOps
// without cloning away URI-loaded identity or the server verification settings
// that were effective for the original URI.
func ApplyMongoTLS(clientOps *options.ClientOptions, originalTLSEnabled bool, tlsConfig MongoTLSConfig) error {
	if tlsConfig.RootCAFile != "" {
		merged, err := MergeTLSConfigWithRootCA(clientOps.TLSConfig, tlsConfig.RootCAFile)
		if err != nil {
			return fmt.Errorf("load rootCaFile[%v] failed: %v", tlsConfig.RootCAFile, err)
		}
		clientOps.SetTLSConfig(merged)
	}
	if tlsConfig.ClientCertificate == nil {
		return nil
	}

	var cfg *tls.Config
	if clientOps.TLSConfig != nil {
		cfg = clientOps.TLSConfig.Clone()
	} else {
		cfg = &tls.Config{}
	}
	if !originalTLSEnabled && tlsConfig.RootCAFile == "" {
		// The URI did not enable TLS originally, so inactive tlsInsecure /
		// sslInsecure options must not start skipping verification just
		// because a configured certificate enabled TLS.
		cfg.InsecureSkipVerify = false
		cfg.VerifyConnection = nil
		cfg.VerifyPeerCertificate = nil
	}
	cfg.Certificates = []tls.Certificate{*tlsConfig.ClientCertificate}
	cfg.GetClientCertificate = nil
	clientOps.SetTLSConfig(cfg)
	return nil
}

// NewChainVerifyingTLSConfig loads the CA bundle in caFile and returns a client
// TLS config that verifies the peer certificate chain against it. Hostname
// verification stays disabled because endpoints may be addressed by IP while
// their certificates only carry DNS SANs; setting InsecureSkipVerify alone
// would disable the chain check as well. A certificate issued by the same CA
// for another hostname is therefore still accepted, so the CA should only sign
// the endpoints that MongoShake connects to.
func NewChainVerifyingTLSConfig(caFile string) (*tls.Config, error) {
	data, err := ioutil.ReadFile(caFile)
	if err != nil {
		return nil, err
	}

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("no certificate found in %s", caFile)
	}

	return &tls.Config{
		RootCAs:            roots,
		InsecureSkipVerify: true,
		VerifyConnection: func(cs tls.ConnectionState) error {
			return verifyPeerChain(cs, roots)
		},
	}, nil
}

// MergeTLSConfigWithRootCA layers the chain-verifying CA configuration from
// caFile over base. Client identity fields already present in base (for
// example the certificate loaded from tlsCertificateKeyFile in the URI) are
// preserved, while the configured CA stays authoritative for server
// verification.
func MergeTLSConfigWithRootCA(base *tls.Config, caFile string) (*tls.Config, error) {
	chainConfig, err := NewChainVerifyingTLSConfig(caFile)
	if err != nil {
		return nil, err
	}
	if base == nil {
		return chainConfig, nil
	}

	merged := base.Clone()
	merged.RootCAs = chainConfig.RootCAs
	merged.InsecureSkipVerify = chainConfig.InsecureSkipVerify
	merged.VerifyConnection = chainConfig.VerifyConnection
	return merged, nil
}

// verifyPeerChain checks the chain only; DNSName is deliberately left empty so
// hostname mismatches keep working.
func verifyPeerChain(cs tls.ConnectionState, roots *x509.CertPool) error {
	if len(cs.PeerCertificates) == 0 {
		return fmt.Errorf("server presented no certificate")
	}

	intermediates := x509.NewCertPool()
	for _, cert := range cs.PeerCertificates[1:] {
		intermediates.AddCert(cert)
	}

	_, err := cs.PeerCertificates[0].Verify(x509.VerifyOptions{
		Roots:         roots,
		Intermediates: intermediates,
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	if err != nil {
		return fmt.Errorf("server certificate chain verification failed: %v", err)
	}

	return nil
}
