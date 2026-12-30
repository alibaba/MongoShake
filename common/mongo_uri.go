package utils

import (
	"fmt"
	"net/url"
	"sort"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo/address"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"
)

// MongoURIClientDeclarations reports client-identity options declared in a
// MongoDB URI. It scans the raw query tokens so declarations are still visible
// when the option value is empty, the file is missing, or URI TLS is disabled.
type MongoURIClientDeclarations struct {
	ClientCertificate bool
	ClientKeyPassword bool
}

// ScanMongoURIClientDeclarations applies the driver's query option parsing
// rules after the same URI encoding used by connection setup.
func ScanMongoURIClientDeclarations(rawURL string) (MongoURIClientDeclarations, error) {
	encoded, err := EncodeMongoURI(rawURL)
	if err != nil {
		return MongoURIClientDeclarations{}, err
	}
	return scanEncodedClientDeclarations(encoded)
}

func scanEncodedClientDeclarations(encoded string) (MongoURIClientDeclarations, error) {
	var declarations MongoURIClientDeclarations
	queryStart := strings.IndexByte(encoded, '?')
	if queryStart < 0 || queryStart == len(encoded)-1 {
		return declarations, nil
	}
	query := encoded[queryStart+1:]
	for i := 0; i < len(query); {
		j := i
		for j < len(query) && query[j] != '&' && query[j] != ';' {
			j++
		}
		segment := query[i:j]
		if segment != "" {
			keyRaw, _, hasValue := strings.Cut(segment, "=")
			if hasValue {
				key, err := url.QueryUnescape(keyRaw)
				if err != nil {
					return declarations, fmt.Errorf("invalid MongoDB URI query option key")
				}
				switch strings.ToLower(key) {
				case "tlscertificatekeyfile", "sslclientcertificatekeyfile",
					"tlscertificatefile", "tlsprivatekeyfile":
					declarations.ClientCertificate = true
				case "tlscertificatekeyfilepassword", "sslclientcertificatekeypassword":
					declarations.ClientKeyPassword = true
				}
			}
		}
		if j < len(query) {
			j++
		}
		i = j
	}
	return declarations, nil
}

// MongoURIInfo captures the driver-parsed TLS and dial-topology properties of
// a MongoDB URI.
type MongoURIInfo struct {
	EncodedURL                string
	Hosts                     []string
	TCP                       bool
	TLS                       bool
	TLSInsecure               bool
	SSLCaFile                 string
	SSLCaFileSet              bool
	DirectConnection          bool
	ReplicaSet                string
	LoadBalanced              bool
	ClientCertificateDeclared bool
	ClientKeyPasswordDeclared bool
}

// InspectMongoURI parses rawURL through EncodeMongoURI and the driver's
// connection string parser, matching the path used by real connections.
func InspectMongoURI(rawURL string) (*MongoURIInfo, error) {
	encoded, err := EncodeMongoURI(rawURL)
	if err != nil {
		return nil, err
	}
	declarations, err := scanEncodedClientDeclarations(encoded)
	if err != nil {
		return nil, err
	}
	cs, err := connstring.ParseAndValidate(encoded)
	if err != nil {
		return nil, err
	}

	info := &MongoURIInfo{
		EncodedURL:                encoded,
		TCP:                       true,
		TLS:                       cs.SSL,
		TLSInsecure:               cs.SSL && cs.SSLInsecure,
		SSLCaFile:                 cs.SSLCaFile,
		SSLCaFileSet:              cs.SSLCaFileSet,
		DirectConnection:          cs.DirectConnection || cs.Connect == connstring.SingleConnect,
		ReplicaSet:                cs.ReplicaSet,
		LoadBalanced:              cs.LoadBalanced,
		ClientCertificateDeclared: declarations.ClientCertificate,
		ClientKeyPasswordDeclared: declarations.ClientKeyPassword,
	}
	hosts := make([]string, 0, len(cs.Hosts))
	for _, host := range cs.Hosts {
		canonical := address.Address(host).Canonicalize()
		if canonical.Network() == "unix" {
			info.TCP = false
		}
		if canonical == "" {
			return nil, fmt.Errorf("invalid MongoDB host")
		}
		hosts = append(hosts, string(canonical))
	}
	sort.Strings(hosts)
	info.Hosts = hosts
	return info, nil
}

// enableTLSInMongoURI rewrites only the tls/ssl query switch tokens of an
// encoded MongoDB URI so the driver builds a TLS config before client
// certificate identity is attached. Other tokens keep their order, duplicates
// and escaping.
func enableTLSInMongoURI(encodedURL string) (string, error) {
	base := encodedURL
	query := ""
	hasQuery := false
	if idx := strings.IndexByte(encodedURL, '?'); idx >= 0 {
		base = encodedURL[:idx]
		query = encodedURL[idx+1:]
		hasQuery = true
	}
	schemeEnd := strings.Index(base, "://")
	if schemeEnd < 0 {
		return "", fmt.Errorf("invalid MongoDB URI scheme")
	}
	if !strings.Contains(base[schemeEnd+3:], "/") {
		base += "/"
	}
	if !hasQuery {
		return base + "?tls=true", nil
	}

	var b strings.Builder
	b.WriteString(base)
	b.WriteByte('?')
	found := false
	for i := 0; i < len(query); {
		j := i
		for j < len(query) && query[j] != '&' && query[j] != ';' {
			j++
		}
		segment := query[i:j]
		rewritten, isTLS, err := rewriteTLSQueryToken(segment)
		if err != nil {
			return "", err
		}
		if isTLS {
			found = true
		}
		b.WriteString(rewritten)
		if j < len(query) {
			b.WriteByte(query[j])
			j++
		}
		i = j
	}
	if !found {
		if len(query) > 0 && query[len(query)-1] != '&' && query[len(query)-1] != ';' {
			b.WriteByte('&')
		}
		b.WriteString("tls=true")
	}
	return b.String(), nil
}

func rewriteTLSQueryToken(segment string) (string, bool, error) {
	if segment == "" {
		return segment, false, nil
	}
	keyRaw, _, hasValue := strings.Cut(segment, "=")
	if !hasValue {
		return segment, false, nil
	}
	key, err := url.QueryUnescape(keyRaw)
	if err != nil {
		return "", false, fmt.Errorf("invalid MongoDB URI query option key")
	}
	switch strings.ToLower(key) {
	case "tls", "ssl":
		return keyRaw + "=true", true, nil
	}
	return segment, false, nil
}

// MongoURIWriteConcernAcknowledged reports whether the write concern encoded
// in a MongoDB URI is acknowledged under driver v2's semantics (an absent
// write concern defaults to acknowledged).
func MongoURIWriteConcernAcknowledged(rawURL string) (bool, error) {
	encoded, err := EncodeMongoURI(rawURL)
	if err != nil {
		return false, err
	}
	cs, err := connstring.ParseAndValidate(encoded)
	if err != nil {
		return false, err
	}
	wc := &writeconcern.WriteConcern{}
	if cs.WString != "" {
		wc.W = cs.WString
	} else if cs.WNumberSet {
		wc.W = cs.WNumber
	}
	if cs.JSet {
		wc.Journal = &cs.J
	}
	if !wc.IsValid() {
		return false, fmt.Errorf("invalid write concern")
	}
	return wc.Acknowledged(), nil
}

// MongoURIHasWTimeoutMS reports whether the URI explicitly sets wTimeoutMS.
// Driver v2 parses but ignores this option, so startup validation warns rather
// than silently dropping the user's write-concern timeout.
func MongoURIHasWTimeoutMS(rawURL string) bool {
	encoded, err := EncodeMongoURI(rawURL)
	if err != nil {
		return false
	}
	cs, err := connstring.ParseAndValidate(encoded)
	if err != nil {
		return false
	}
	return len(cs.Options["wtimeoutms"]) > 0
}

// MongoURIValidationReason maps driver URI validation errors to a short
// category that never echoes option values, which may contain secrets.
func MongoURIValidationReason(err error) string {
	if err == nil {
		return ""
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "tls and ssl options"):
		return "tls and ssl options must be equivalent"
	case strings.Contains(msg, "must have a / before"):
		return "a '/' is required before query options"
	case strings.Contains(msg, "direct connection cannot be made"):
		return "direct connection cannot use multiple hosts or SRV"
	case strings.Contains(msg, "loadBalanced"):
		return "loadBalanced conflicts with another URI option"
	case strings.Contains(msg, "invalid option value"), strings.Contains(msg, "invalid value for"):
		return "invalid query option value"
	case strings.Contains(msg, "invalid option"):
		return "invalid query option"
	case strings.Contains(msg, "unsupported scheme"):
		return "unsupported URI scheme"
	case strings.Contains(msg, "scheme must be"), strings.Contains(msg, "invalid URI scheme"):
		return "invalid URI scheme"
	case strings.Contains(msg, "missing ':'"):
		return "userinfo must use username:password"
	case strings.Contains(msg, "missing username or password"):
		return "userinfo must include username and password"
	case strings.Contains(msg, "must have at least 1 host"):
		return "URI must include at least one host"
	case strings.Contains(msg, "auth"):
		return "invalid authentication options"
	case strings.Contains(msg, "host"), strings.Contains(msg, "port"):
		return "invalid host or port"
	default:
		return "invalid MongoDB connection options"
	}
}
