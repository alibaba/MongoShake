package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMongoURIHasWTimeoutMS(t *testing.T) {
	cases := []struct {
		uri  string
		want bool
	}{
		{"mongodb://127.0.0.1:27017/?w=majority&wTimeoutMS=250", true},
		{"mongodb://127.0.0.1:27017/?wtimeoutms=250", true},
		{"mongodb://127.0.0.1:27017/?WTimeoutMS=0", true},
		{"mongodb://127.0.0.1:27017/?w=majority", false},
		{"mongodb://127.0.0.1:27017/", false},
		{"not-a-uri", false},
	}
	for _, tc := range cases {
		t.Run(tc.uri, func(t *testing.T) {
			assert.Equal(t, tc.want, MongoURIHasWTimeoutMS(tc.uri))
		})
	}
}
