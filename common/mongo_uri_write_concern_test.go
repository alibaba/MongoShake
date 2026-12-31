package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMongoURIWriteConcernAcknowledged(t *testing.T) {
	cases := []struct {
		name string
		uri  string
		want bool
	}{
		{"default acknowledged", "mongodb://127.0.0.1:27017/", true},
		{"w=1", "mongodb://127.0.0.1:27017/?w=1", true},
		{"w=majority", "mongodb://127.0.0.1:27017/?w=majority", true},
		{"w=0", "mongodb://127.0.0.1:27017/?w=0", false},
		{"w=0&journal=false", "mongodb://127.0.0.1:27017/?w=0&journal=false", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := MongoURIWriteConcernAcknowledged(tc.uri)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestMongoURIWriteConcernRejectsInvalidW0Journal(t *testing.T) {
	_, err := MongoURIWriteConcernAcknowledged("mongodb://127.0.0.1:27017/?w=0&journal=true")
	require.Error(t, err)
}
