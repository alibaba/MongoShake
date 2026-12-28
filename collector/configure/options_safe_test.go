package conf

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestGetSafeOptionsRedactsClientKeyPasswords(t *testing.T) {
	origin := Options
	defer func() { Options = origin }()

	secrets := []string{
		"uri-key-secret",
		"mongo-s-key-secret",
		"tunnel-key-secret",
		"ckpt-key-secret",
		"encoded-key-secret",
	}
	Options = DefaultConfiguration()
	Options.MongoUrls = []string{
		"mongodb://user:uri-pass@source-a:27017/?tlsCertificateKeyFilePassword=uri-key-secret&appName=src",
		"mongodb://source-b:27017/?tlsCertificateKeyFile%50assword=encoded-key-secret#suffix",
	}
	Options.MongoSUrl = "mongodb://mongos-a:27017/?sslClientCertificateKeyPassword=mongo-s-key-secret"
	Options.TunnelAddress = []string{
		"mongodb://target-a:27017/?tlsCertificateKeyFilePassword=tunnel-key-secret",
	}
	Options.CheckpointStorageUrl = "mongodb://checkpoint-a:27017/?sslClientCertificateKeyPassword=ckpt-key-secret"

	raw, err := json.Marshal(GetSafeOptions())
	if err != nil {
		t.Fatalf("marshal safe options: %v", err)
	}
	serialized := string(raw)
	for _, secret := range secrets {
		if strings.Contains(serialized, secret) {
			t.Fatalf("safe options leaked client key password %q: %s", secret, serialized)
		}
	}
	if strings.Contains(serialized, "uri-pass") {
		t.Fatalf("safe options leaked URI user password: %s", serialized)
	}
	for _, masked := range []string{
		"tlsCertificateKeyFilePassword=***",
		"sslClientCertificateKeyPassword=***",
		"tlsCertificateKeyFile%50assword=***",
		"user:***@",
	} {
		if !strings.Contains(serialized, masked) {
			t.Fatalf("safe options missing masked marker %q: %s", masked, serialized)
		}
	}
}
