package utils

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

func TestReadConcernFor(t *testing.T) {
	cases := []struct {
		level string
		want  *readconcern.ReadConcern
	}{
		{ReadWriteConcernDefault, nil},
		{ReadWriteConcernLocal, readconcern.Local()},
		{ReadWriteConcernMajority, readconcern.Majority()},
		{ReadWriteConcernLinearizable, readconcern.Linearizable()},
		{ReadWriteConcernAvailable, readconcern.Available()},
		{"snapshot", readconcern.Snapshot()},
	}
	for _, c := range cases {
		t.Run("level="+c.level, func(t *testing.T) {
			got, err := readConcernFor(c.level)
			require.NoError(t, err)
			assert.Equal(t, c.want, got)
		})
	}
}

func TestReadConcernForRejectsUnknown(t *testing.T) {
	got, err := readConcernFor("bogus")
	require.Error(t, err)
	assert.Nil(t, got)
	assert.Contains(t, err.Error(), "bogus")
}

func TestBuildClientOptionsConcerns(t *testing.T) {
	opts, err := buildMongoClientOptions("mongodb://127.0.0.1:27030", VarMongoConnectModePrimary,
		true, ReadWriteConcernLocal, ReadWriteConcernMajority, MongoTLSConfig{}, nil)
	require.NoError(t, err)
	assert.Equal(t, readconcern.Local(), opts.ReadConcern)
	assert.Equal(t, writeconcern.Majority(), opts.WriteConcern)
	assert.Equal(t, readpref.Primary(), opts.ReadPreference)
	require.NotNil(t, opts.ConnectTimeout)
	assert.Equal(t, 20*time.Minute, *opts.ConnectTimeout)
}

func TestBuildClientOptionsDefaultConcernsUnset(t *testing.T) {
	opts, err := buildMongoClientOptions("mongodb://127.0.0.1:27030", VarMongoConnectModePrimary,
		true, ReadWriteConcernDefault, ReadWriteConcernDefault, MongoTLSConfig{}, nil)
	require.NoError(t, err)
	assert.Nil(t, opts.ReadConcern)
	assert.Nil(t, opts.WriteConcern)
}

func TestBuildClientOptionsStandaloneSetsDirect(t *testing.T) {
	opts, err := buildMongoClientOptions("mongodb://127.0.0.1:27030", VarMongoConnectModeStandalone,
		false, ReadWriteConcernDefault, ReadWriteConcernDefault, MongoTLSConfig{}, nil)
	require.NoError(t, err)
	require.NotNil(t, opts.Direct)
	assert.True(t, *opts.Direct)
	assert.Equal(t, readpref.Nearest(), opts.ReadPreference)
	require.NotNil(t, opts.ConnectTimeout)
	assert.Equal(t, time.Duration(0), *opts.ConnectTimeout)
}

func TestBuildClientOptionsSecondaryPreferred(t *testing.T) {
	opts, err := buildMongoClientOptions("mongodb://127.0.0.1:27030", VarMongoConnectModeSecondaryPreferred,
		true, ReadWriteConcernDefault, ReadWriteConcernDefault, MongoTLSConfig{}, nil)
	require.NoError(t, err)
	assert.Equal(t, readpref.SecondaryPreferred(), opts.ReadPreference)
}

func TestBuildClientOptionsRejectsUnknownReadConcern(t *testing.T) {
	_, err := buildMongoClientOptions("mongodb://127.0.0.1:27030", VarMongoConnectModePrimary,
		true, "bogus", ReadWriteConcernDefault, MongoTLSConfig{}, nil)
	require.Error(t, err)
}

func TestBuildClientOptionsMapsSocketTimeoutMS(t *testing.T) {
	opts, err := buildMongoClientOptions("mongodb://127.0.0.1:27030/?socketTimeoutMS=100",
		VarMongoConnectModePrimary, true, ReadWriteConcernDefault, ReadWriteConcernDefault,
		MongoTLSConfig{}, nil)
	require.NoError(t, err)
	require.NotNil(t, opts.Timeout)
	assert.Equal(t, 100*time.Millisecond, *opts.Timeout)
}

func TestBuildClientOptionsExplicitTimeoutMSTakesPrecedence(t *testing.T) {
	opts, err := buildMongoClientOptions("mongodb://127.0.0.1:27030/?timeoutMS=250&socketTimeoutMS=100",
		VarMongoConnectModePrimary, true, ReadWriteConcernDefault, ReadWriteConcernDefault,
		MongoTLSConfig{}, nil)
	require.NoError(t, err)
	require.NotNil(t, opts.Timeout)
	assert.Equal(t, 250*time.Millisecond, *opts.Timeout)
}

func TestBuildClientOptionsZeroSocketTimeoutLeavesNoDeadline(t *testing.T) {
	opts, err := buildMongoClientOptions("mongodb://127.0.0.1:27030/?socketTimeoutMS=0",
		VarMongoConnectModePrimary, true, ReadWriteConcernDefault, ReadWriteConcernDefault,
		MongoTLSConfig{}, nil)
	require.NoError(t, err)
	assert.Nil(t, opts.Timeout)
}
