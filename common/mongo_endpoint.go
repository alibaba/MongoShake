package utils

import (
	"net"
	"sort"
	"strings"

	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"
)

// MongoEndpointHosts parses rawURL through the same URI preparation and
// connection-string parser used for real connections, returning the normalized
// host set. Bare hosts get the default MongoDB port so "host" and
// "host:27017" match the same endpoint.
func MongoEndpointHosts(rawURL string) ([]string, bool) {
	encoded, err := EncodeMongoURI(rawURL)
	if err != nil {
		return nil, false
	}
	cs, err := connstring.ParseAndValidate(encoded)
	if err != nil {
		return nil, false
	}

	hosts := make([]string, 0, len(cs.Hosts))
	for _, host := range cs.Hosts {
		normalized := strings.ToLower(strings.TrimSpace(host))
		if normalized == "" {
			return nil, false
		}
		if cs.Scheme == connstring.SchemeMongoDB {
			normalized = withDefaultMongoPort(normalized)
		}
		hosts = append(hosts, normalized)
	}
	sort.Strings(hosts)
	return hosts, true
}

func withDefaultMongoPort(host string) string {
	if _, port, err := net.SplitHostPort(host); err == nil && port != "" {
		return host
	}
	return host + ":27017"
}
