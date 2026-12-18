package utils

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSafeMongoTarget(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "strips userinfo path and query secrets",
			in: "mongodb://fakeuser:fakepass@127.0.0.1:27017/admin?" +
				"authSource=admin&authMechanismProperties=AWS_SESSION_TOKEN:fakesecret&tlsCertificateKeyFile=/secret/key.pem",
			want: "mongodb://127.0.0.1:27017",
		},
		{
			name: "multi host",
			in:   "mongodb://user:pass@h1:27017,h2.example.com:27018/admin?replicaSet=rs0",
			want: "mongodb://h1:27017,h2.example.com:27018",
		},
		{
			name: "no auth",
			in:   "mongodb://127.0.0.1:27017",
			want: "mongodb://127.0.0.1:27017",
		},
		{
			name: "srv",
			in:   "mongodb+srv://user:pass@cluster0.example.com/admin?retryWrites=true",
			want: "mongodb+srv://cluster0.example.com",
		},
		{
			name: "ipv6",
			in:   "mongodb://user:pass@[::1]:27017/admin?authSource=admin",
			want: "mongodb://[::1]:27017",
		},
		{
			name: "encoded userinfo",
			in:   "mongodb://user:p%40ss@host:27017/admin",
			want: "mongodb://host:27017",
		},
		{
			name: "placeholder on bad host",
			in:   "mongodb://fakeuser:fakepass@bad uri",
			want: "<mongo-target>",
		},
		{
			name: "placeholder on ambiguous at in query",
			in:   "mongodb://fakeuser:fakepass@host:27017/admin?x=a@b",
			want: "<mongo-target>",
		},
		{
			name: "placeholder on ambiguous at in path",
			in:   "mongodb://fakeuser:fakepass@host:27017/a@b",
			want: "<mongo-target>",
		},
		{
			name: "placeholder on multiple at in authority",
			in:   "mongodb://u@h1@h2/admin",
			want: "<mongo-target>",
		},
		{
			name: "placeholder on unsupported scheme",
			in:   "http://user:pass@host:27017/admin",
			want: "<mongo-target>",
		},
		{
			name: "placeholder on srv port",
			in:   "mongodb+srv://user:pass@host:27017/admin",
			want: "<mongo-target>",
		},
		{
			name: "placeholder on multiple srv hosts",
			in:   "mongodb+srv://user:pass@h1,h2/admin",
			want: "<mongo-target>",
		},
		{
			name: "placeholder on srv ipv6 literal",
			in:   "mongodb+srv://user:pass@[::1]/admin",
			want: "<mongo-target>",
		},
		{
			name: "placeholder on invalid port",
			in:   "mongodb://user:pass@host:70000/admin",
			want: "<mongo-target>",
		},
		{
			name: "placeholder on zero port",
			in:   "mongodb://user:pass@host:0/admin",
			want: "<mongo-target>",
		},
		{
			name: "placeholder on invalid ipv6",
			in:   "mongodb://user:pass@[bad]:27017/admin",
			want: "<mongo-target>",
		},
		{
			name: "placeholder on missing hosts",
			in:   "mongodb://user:pass@/admin",
			want: "<mongo-target>",
		},
		{
			name: "placeholder on empty authority",
			in:   "mongodb://",
			want: "<mongo-target>",
		},
		{
			name: "strips userinfo and path without query",
			in:   "mongodb://user:pass@host:27017/admin",
			want: "mongodb://host:27017",
		},
		{
			name: "placeholder on missing scheme delimiter",
			in:   "user:pass@host:27017/admin",
			want: "<mongo-target>",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := SafeMongoTarget(c.in)
			assert.Equal(t, c.want, got)
			for _, secret := range []string{
				"fakeuser", "fakepass", "fakesecret", "secret/key.pem",
				"authMechanismProperties", "tlsCertificateKeyFile", "authSource", "replicaSet",
			} {
				assert.NotContains(t, got, secret)
			}
		})
	}
}

func TestSafeMongoTargetForURL(t *testing.T) {
	assert.Equal(t, "mongodb://127.0.0.1:27030",
		SafeMongoTargetForURL("mongodb://fakeuser:f@kepass@127.0.0.1:27030/admin?replicaSet=rs"))
	assert.Equal(t, "mongodb://127.0.0.1:27030",
		SafeMongoTargetForURL("mongodb://fakeuser:f%40kepass@127.0.0.1:27030/admin"))
	assert.Equal(t, "<mongo-target>", SafeMongoTargetForURL("mongodb://fakeuser:fakepass@bad uri"))
	// An '@' inside a query or path must never be mistaken for a userinfo
	// delimiter by the EncodeMongoURI fallback.
	for _, raw := range []string{
		"mongodb://127.0.0.1:27017/admin?x=secret@host",
		"mongodb://127.0.0.1:27017/admin/a@host",
		"mongodb://user:pass@127.0.0.1:27017/admin?x=secret@host",
	} {
		assert.Equal(t, "<mongo-target>", SafeMongoTargetForURL(raw), "raw=%s", raw)
	}
}

func TestNewMongoCommunityConnRedactsTargetInErrors(t *testing.T) {
	_secrets := []string{
		"fakeuser", "fakepass", "fakesecret", "fakesecret%zz", "secret/key.pem", "secret/key%zz",
		"authMechanismProperties", "AWS_SESSION_TOKEN", "tlsCertificateKeyFile",
	}
	targets := []string{
		"mongodb://fakeuser:fakepass@bad uri:27017/admin?" +
			"authMechanismProperties=AWS_SESSION_TOKEN:fakesecret&tlsCertificateKeyFile=/secret/key.pem",
		"mongodb://fakeuser:fakepass@127.0.0.1:99999/admin?" +
			"authMechanismProperties=AWS_SESSION_TOKEN:fakesecret&tlsCertificateKeyFile=/secret/key.pem",
		"mongodb://fakeuser:fakepass@127.0.0.1:27017/admin?tlsCertificateKeyFile=/secret/key%zz",
		"mongodb://fakeuser:fakepass@127.0.0.1:27017/admin?" +
			"authMechanismProperties=AWS_SESSION_TOKEN:fakesecret%zz",
	}
	for _, target := range targets {
		_, err := NewMongoCommunityConn(target, VarMongoConnectModePrimary, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault, "")
		require.Error(t, err, "malformed target must fail to connect")
		assert.NotNil(t, errors.Unwrap(err), "wrapped error must keep its cause chain")
		msg := err.Error()
		for _, secret := range _secrets {
			assert.NotContains(t, msg, secret)
		}
	}
}

func TestSanitizeTargetErrorInvalidQueryEscape(t *testing.T) {
	encodedURL := "mongodb://fakeuser:fakepass@127.0.0.1:27017/admin?" +
		"authMechanismProperties=AWS_SESSION_TOKEN:fakesecret%zz&tlsCertificateKeyFile=/secret/key%zz"
	rawURL := "mongodb://fakeuser:fakepass@127.0.0.1:27017/admin?" +
		"authMechanismProperties=AWS_SESSION_TOKEN:fakesecret%zz;tlsCertificateKeyFile=/secret/key%zz"
	cases := []string{
		`invalid option value "/secret/key%zz": invalid URL escape "%zz"`,
		"invalid URI options: AWS_SESSION_TOKEN:fakesecret%zz",
		"invalid URI options: \"AWS_SESSION_TOKEN:fakesecret%zz\"",
		"option tlsCertificateKeyFile=/secret/key%zz is invalid",
	}
	for _, msg := range cases {
		sanitized := sanitizeTargetError(errors.New(msg), encodedURL, rawURL)
		require.Error(t, sanitized)
		for _, secret := range []string{"fakesecret%zz", "/secret/key%zz", "fakeuser", "fakepass"} {
			assert.NotContains(t, sanitized.Error(), secret, "msg=%q", msg)
		}
	}
}

func TestSanitizeTargetError(t *testing.T) {
	rawURL := "mongodb://fakeuser:f@kepass@127.0.0.1:27017/admin?" +
		"authMechanismProperties=AWS_SESSION_TOKEN:fakesecret&tlsCertificateKeyFile=/secret/key.pem"
	encodedURL := "mongodb://fakeuser:f%40kepass@127.0.0.1:27017/admin?" +
		"authMechanismProperties=AWS_SESSION_TOKEN:fakesecret&tlsCertificateKeyFile=%2Fsecret%2Fkey.pem"
	original := fmt.Errorf("dial %s with %s user fakeuser pass f@kepass token fakesecret file /secret/key.pem",
		encodedURL, rawURL)

	sanitized := sanitizeTargetError(original, encodedURL, rawURL)
	require.Error(t, sanitized)
	assert.True(t, errors.Is(sanitized, original), "underlying error must stay discoverable")
	for _, secret := range []string{
		"fakeuser", "f@kepass", "f%40kepass", "fakesecret", "/secret/key.pem", "%2Fsecret%2Fkey.pem",
		"authMechanismProperties", "tlsCertificateKeyFile",
	} {
		assert.NotContains(t, sanitized.Error(), secret)
	}
	assert.Contains(t, sanitized.Error(), "mongodb://127.0.0.1:27017")
	assert.NotContains(t, sanitized.Error(), "<mongo-target>")

	plain := errors.New("server selection timeout")
	assert.Same(t, plain, sanitizeTargetError(plain, encodedURL, rawURL),
		"messages without target material should pass through unchanged")
}
