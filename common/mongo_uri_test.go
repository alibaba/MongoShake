package utils

import (
	"reflect"
	"testing"
)

func TestScanMongoURIClientDeclarations(t *testing.T) {
	cases := []struct {
		name string
		uri  string
		cert bool
		pass bool
	}{
		{
			name: "merged uri certificate",
			uri:  "mongodb://host/?tlsCertificateKeyFile=/tmp/cert.pem",
			cert: true,
		},
		{
			name: "legacy alias and case",
			uri:  "mongodb://host/?sslclientcertificatekeyfile=/tmp/cert.pem",
			cert: true,
		},
		{
			name: "separate certificate file",
			uri:  "mongodb://host/?tlsCertificateFile=/tmp/cert.pem",
			cert: true,
		},
		{
			name: "separate private key file",
			uri:  "mongodb://host/?tlsPrivateKeyFile=/tmp/key.pem",
			cert: true,
		},
		{
			name: "empty declaration still counts",
			uri:  "mongodb://host/?tlsCertificateKeyFile=",
			cert: true,
		},
		{
			name: "encoded option name",
			uri:  "mongodb://host/?tlsCertificateKeyFile%50assword=secret&appName=src",
			pass: true,
		},
		{
			name: "legacy password alias with semicolon",
			uri:  "mongodb://host/?appName=src;sslClientCertificateKeyPassword=secret",
			pass: true,
		},
		{
			name: "value containing option name does not match",
			uri:  "mongodb://host/?appName=tlsCertificateKeyFilePassword",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ScanMongoURIClientDeclarations(tc.uri)
			if err != nil {
				t.Fatalf("scan declarations: %v", err)
			}
			if got.ClientCertificate != tc.cert || got.ClientKeyPassword != tc.pass {
				t.Fatalf("declarations = %+v, want cert=%v pass=%v", got, tc.cert, tc.pass)
			}
		})
	}
}

func TestInspectMongoURI(t *testing.T) {
	info, err := InspectMongoURI("mongodb://user:pa#ss@host-a:27017,host-b/?replicaSet=rs&tls=true&tlsCAFile=/ca.pem")
	if err != nil {
		t.Fatalf("inspect URI: %v", err)
	}
	if !info.TCP || !info.TLS || info.TLSInsecure {
		t.Fatalf("unexpected transport/TLS info: %+v", info)
	}
	if info.SSLCaFile != "/ca.pem" || info.ReplicaSet != "rs" || info.DirectConnection {
		t.Fatalf("unexpected CA/topology info: %+v", info)
	}
	wantHosts := []string{"host-a:27017", "host-b:27017"}
	if !reflect.DeepEqual(info.Hosts, wantHosts) {
		t.Fatalf("hosts = %v, want %v", info.Hosts, wantHosts)
	}

	inactive, err := InspectMongoURI("mongodb://host-a/?tls=false&tlsInsecure=true")
	if err != nil {
		t.Fatalf("inspect URI: %v", err)
	}
	if inactive.TLS || inactive.TLSInsecure {
		t.Fatalf("inactive insecure option must not be effective: %+v", inactive)
	}

	dotSocket, err := InspectMongoURI("mongodb://fixture.sock/")
	if err != nil {
		t.Fatalf("inspect dot-sock URI: %v", err)
	}
	if dotSocket.TCP {
		t.Fatalf("driver treats a .sock suffix as a unix socket: %+v", dotSocket)
	}
	dotSocketPort, err := InspectMongoURI("mongodb://fixture.sock:27017/")
	if err != nil {
		t.Fatalf("inspect dot-sock-with-port URI: %v", err)
	}
	if !dotSocketPort.TCP {
		t.Fatalf("driver treats fixture.sock:27017 as TCP: %+v", dotSocketPort)
	}

	direct, err := InspectMongoURI("mongodb://%2Ftmp%2Fmongodb.sock/?directConnection=true")
	if err != nil {
		t.Fatalf("inspect unix socket URI: %v", err)
	}
	if direct.TCP {
		t.Fatalf("unix socket URI must not be TCP: %+v", direct)
	}
	if !direct.DirectConnection {
		t.Fatalf("direct flag not detected: %+v", direct)
	}
	loadBalanced, err := InspectMongoURI("mongodb://host-a/?loadBalanced=true")
	if err != nil {
		t.Fatalf("inspect loadBalanced URI: %v", err)
	}
	if !loadBalanced.LoadBalanced {
		t.Fatalf("loadBalanced flag not detected: %+v", loadBalanced)
	}
}

func TestEnableTLSInMongoURIPreservesTokens(t *testing.T) {
	cases := []struct {
		name     string
		encoded  string
		expected string
	}{
		{
			name:     "no path no query adds slash and switch",
			encoded:  "mongodb://host-a",
			expected: "mongodb://host-a/?tls=true",
		},
		{
			name:     "existing query appends switch",
			encoded:  "mongodb://host-a/?z=1&authSource=mydb&z=2",
			expected: "mongodb://host-a/?z=1&authSource=mydb&z=2&tls=true",
		},
		{
			name:     "tls false rewritten in place and order preserved",
			encoded:  "mongodb://host-a/?z=1&tls=false;authMechanism=SCRAM-SHA-1&z=2",
			expected: "mongodb://host-a/?z=1&tls=true;authMechanism=SCRAM-SHA-1&z=2",
		},
		{
			name:     "ssl false rewritten in place",
			encoded:  "mongodb://host-a/?appName=src&ssl=false",
			expected: "mongodb://host-a/?appName=src&ssl=true",
		},
		{
			name:     "both switches rewritten",
			encoded:  "mongodb://host-a/?tls=false&ssl=false&appName=src",
			expected: "mongodb://host-a/?tls=true&ssl=true&appName=src",
		},
		{
			name:     "encoded option name preserved",
			encoded:  "mongodb://host-a/?tl%73=false&appName=src",
			expected: "mongodb://host-a/?tl%73=true&appName=src",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := enableTLSInMongoURI(tc.encoded)
			if err != nil {
				t.Fatalf("enable TLS: %v", err)
			}
			if got != tc.expected {
				t.Fatalf("enableTLSInMongoURI(%q) = %q, want %q", tc.encoded, got, tc.expected)
			}
		})
	}
}

func TestMongoEndpointHostsUnixSocketCaseInsensitive(t *testing.T) {
	upper, ok := MongoEndpointHosts("mongodb://%2Ftmp%2FFoo.sock/")
	if !ok {
		t.Fatal("expected upper-case socket URI to parse")
	}
	lower, ok := MongoEndpointHosts("mongodb://%2Ftmp%2Ffoo.sock/")
	if !ok {
		t.Fatal("expected lower-case socket URI to parse")
	}
	if !reflect.DeepEqual(upper, lower) {
		t.Fatalf("socket host normalization must keep #1097 case folding: %v != %v", upper, lower)
	}
}
