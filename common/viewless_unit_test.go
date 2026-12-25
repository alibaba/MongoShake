package utils

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestWriteException(t *testing.T) {
	we := mongo.WriteException{
		WriteErrors: mongo.WriteErrors{
			{Index: 0, Code: 11000, Message: "E11000 duplicate key"},
			{Index: 2, Code: 13, Message: "Unauthorized"},
		},
	}
	dup, realErr := ClassifyBulkWriteErrors(we)
	assert.Equal(t, []int{0}, dup)
	assert.NotNil(t, realErr)
	assert.Contains(t, realErr.Error(), "Unauthorized")

	idx, msg, isDup := FindFirstErrorIndexAndMessageN(we)
	assert.Equal(t, 0, idx)
	assert.Contains(t, msg, "E11000")
	assert.True(t, isDup)

	onlyDup := mongo.WriteException{
		WriteErrors: mongo.WriteErrors{
			{Index: 1, Code: 11000, Message: "dup"},
			{Index: 3, Code: 11000, Message: "dup2"},
		},
	}
	dup, realErr = ClassifyBulkWriteErrors(onlyDup)
	assert.Equal(t, []int{1, 3}, dup)
	assert.Nil(t, realErr)

	wcErr := mongo.WriteException{
		WriteErrors:       mongo.WriteErrors{{Index: 0, Code: 11000, Message: "dup"}},
		WriteConcernError: &mongo.WriteConcernError{Code: 64, Message: "wtimeout"},
	}
	dup, realErr = ClassifyBulkWriteErrors(wcErr)
	assert.Equal(t, []int{0}, dup)
	assert.NotNil(t, realErr)
	assert.Contains(t, realErr.Error(), "wtimeout")

	// BulkWriteException path remains supported.
	bwErr := mongo.BulkWriteException{
		WriteErrors: []mongo.BulkWriteError{
			{WriteError: mongo.WriteError{Index: 4, Code: 11000, Message: "dup"}},
			{WriteError: mongo.WriteError{Index: 5, Code: 121, Message: "doc validation"}},
		},
	}
	dup, realErr = ClassifyBulkWriteErrors(bwErr)
	assert.Equal(t, []int{4}, dup)
	assert.NotNil(t, realErr)
	assert.Contains(t, realErr.Error(), "validation")

	// Non-write errors pass through as realErr.
	other := errors.New("network down")
	dup, realErr = ClassifyBulkWriteErrors(other)
	assert.Nil(t, dup)
	assert.Equal(t, other, realErr)

	// Write error with duplicate + non-dup WriteErrors in RunCommand-style exception
	// must not be reported as pure duplicate.
	we2 := mongo.WriteException{
		WriteErrors: mongo.WriteErrors{
			{Index: 0, Code: 11000, Message: "dup"},
			{Index: 1, Code: 121, Message: "validation"},
		},
	}
	dup, realErr = ClassifyBulkWriteErrors(we2)
	assert.Equal(t, []int{0}, dup)
	assert.NotNil(t, realErr)
}

func TestViewlessUnitSafeMongoTarget(t *testing.T) {
	cases := []struct {
		raw  string
		want string
	}{
		{
			"mongodb://fakeuser:fakepass@127.0.0.1:27017,127.0.0.1:27018/admin?authMechanismProperties=AWS_SESSION_TOKEN:fakesecret",
			"mongodb://127.0.0.1:27017,127.0.0.1:27018",
		},
		{
			"mongodb+srv://fakeuser:fakepass@cluster.example.com/admin?tls=true&authSource=admin",
			"mongodb+srv://cluster.example.com",
		},
		// Malformed / ambiguous URIs must use the fixed placeholder, never a
		// query/path fragment that the driver parser could treat as a host.
		{"mongodb://host:27017/admin?appName=user@domain", "<mongo-target>"},
		{"mongodb://user:pa/ss@host:27017/db", "<mongo-target>"},
		{"mongodb://fakeuser:fakepass@bad uri", "<mongo-target>"},
		{"mongodb://a@b@host:27017/admin", "<mongo-target>"},
		{"mongodb+srv://user:pass@cluster.example.com:27017/admin", "<mongo-target>"},
		{"fakeuser:fakepass@host:27017", "<mongo-target>"},
		{"mongodb://[::1]:27017/admin", "mongodb://[::1]:27017"},
		{"mongodb://[::1/admin", "<mongo-target>"},
	}
	for _, tc := range cases {
		got := SafeMongoTarget(tc.raw)
		assert.Equal(t, tc.want, got)
		for _, secret := range []string{"fakeuser", "fakepass", "fakesecret", "authMechanismProperties", "authSource", "user@domain"} {
			assert.NotContains(t, got, secret)
		}
	}
}
