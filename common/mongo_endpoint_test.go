package utils

import (
	"reflect"
	"testing"
)

func TestMongoEndpointHosts(t *testing.T) {
	cases := []struct {
		name  string
		raw   string
		hosts []string
		ok    bool
	}{
		{
			name:  "bare host uses default port",
			raw:   "mongodb://source-a/?replicaSet=rs",
			hosts: []string{"source-a:27017"},
			ok:    true,
		},
		{
			name:  "explicit default port matches normalization",
			raw:   "mongodb://source-a:27017/?replicaSet=rs&appName=ckpt",
			hosts: []string{"source-a:27017"},
			ok:    true,
		},
		{
			name:  "different explicit port stays distinct",
			raw:   "mongodb://source-a:27018/?replicaSet=rs",
			hosts: []string{"source-a:27018"},
			ok:    true,
		},
		{
			name:  "unescaped hash in legacy password does not shift host",
			raw:   "mongodb://user:pa#ss@checkpoint-b:27017/?replicaSet=rs",
			hosts: []string{"checkpoint-b:27017"},
			ok:    true,
		},
		{
			name:  "host order is normalized",
			raw:   "mongodb://source-b:27018,source-a:27017/?replicaSet=rs",
			hosts: []string{"source-a:27017", "source-b:27018"},
			ok:    true,
		},
		{
			name:  "ipv6 bare host gets default port",
			raw:   "mongodb://[::1]/?directConnection=true",
			hosts: []string{"[::1]:27017"},
			ok:    true,
		},
		{
			name: "invalid URI",
			raw:  "not-a-mongo-uri",
			ok:   false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := MongoEndpointHosts(tc.raw)
			if ok != tc.ok {
				t.Fatalf("MongoEndpointHosts(%q) ok = %v, want %v (got %v)", tc.raw, ok, tc.ok, got)
			}
			if !reflect.DeepEqual(got, tc.hosts) {
				t.Fatalf("MongoEndpointHosts(%q) = %v, want %v", tc.raw, got, tc.hosts)
			}
		})
	}
}
