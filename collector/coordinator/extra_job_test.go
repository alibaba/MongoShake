package coordinator

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/unit_test_common"
	"github.com/alibaba/MongoShake/v2/unit_test_common/mtest"
)

var (
	testMongoAddress = unit_test_common.TestUrl
)

// Each case gets a private database rather than the shared "test" one. Every package in
// this repo points at the same server, so a test that drops "test" while another reads it
// makes both results meaningless -- and for a job that polls until it sees an index, an
// index that briefly disappears means it never returns at all.
func extraJobFixture(t *testing.T, db string) *utils.MongoCommunityConn {
	t.Helper()

	conn, err := utils.NewMongoCommunityConn(testMongoAddress, "primary", true,
		utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, "")
	require.NoError(t, err)

	err = conn.Client.Database(db).Drop(context.Background())
	assert.Equal(t, nil, err, "should be equal")

	t.Cleanup(func() {
		_ = conn.Client.Database(db).Drop(context.Background())
		conn.Close()
	})
	return conn
}

func extraJobNamespaces(db string, collections ...string) []string {
	namespaces := make([]string, 0, len(collections))
	for _, collection := range collections {
		namespaces = append(namespaces, db+"."+collection)
	}
	return namespaces
}

func extraJobSources() []*utils.MongoSource {
	return []*utils.MongoSource{{URL: testMongoAddress, ReplicaName: "replica"}}
}

// extraJobCheckOnce drives a single pass of the job and returns when that pass is over,
// which is the property the old innerRun did not have.
func extraJobCheckOnce(t *testing.T, namespaces []string) error {
	t.Helper()

	conn, err := utils.NewMongoCommunityConn(testMongoAddress, utils.VarMongoConnectModeSecondaryPreferred,
		true, utils.ReadWriteConcernMajority, utils.ReadWriteConcernDefault, "")
	require.NoError(t, err)
	t.Cleanup(conn.Close)

	nsList := make([]utils.NS, 0, len(namespaces))
	for _, ns := range namespaces {
		nsList = append(nsList, utils.NewNS(ns))
	}
	return NewCheckUniqueIndexExistsJob(1, namespaces, extraJobSources()).checkOnce(
		[]*utils.MongoCommunityConn{conn}, nsList)
}

// extraJobInnerRun runs the polling job and fails the test instead of hanging it if the
// job does not come back.
func extraJobInnerRun(t *testing.T, job *CheckUniqueIndexExistsJob) error {
	t.Helper()

	done := make(chan error, 1)
	go func() {
		done <- job.innerRun()
	}()

	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		t.Fatal("innerRun did not return")
		return nil
	}
}

func TestExtraJob(t *testing.T) {
	utils.InitialLogger("", "", "debug", true, 1)

	var nr int

	{
		fmt.Printf("TestExtraJob case %d.\n", nr)
		nr++

		db := unit_test_common.UniqueTestDB("extra_job_ut")
		conn := extraJobFixture(t, db)

		// insert data
		_, err := conn.Client.Database(db).Collection("c1").InsertOne(context.Background(),
			bson.M{"x": 1, "y": 2})
		assert.Equal(t, nil, err, "should be equal")
		_, err = conn.Client.Database(db).Collection("c2").InsertOne(context.Background(),
			bson.M{"x": 1, "y": 2})
		assert.Equal(t, nil, err, "should be equal")

		// build index
		indexOptions := options.Index().SetUnique(true)
		_, err = conn.Client.Database(db).Collection("c2").Indexes().CreateOne(context.Background(),
			mongo.IndexModel{
				Keys:    bson.D{{"x", 1}},
				Options: indexOptions,
			})
		assert.Equal(t, nil, err, "should be equal")

		err = extraJobCheckOnce(t, extraJobNamespaces(db, "c1", "c2"))
		assert.NotEqual(t, nil, err, "should be equal")
		assert.Contains(t, err.Error(), "c2", "the error should name the offending collection")
		fmt.Printf("checkOnce err:%v\n", err)
	}

	{
		fmt.Printf("TestExtraJob case %d.\n", nr)
		nr++

		db := unit_test_common.UniqueTestDB("extra_job_ut")
		conn := extraJobFixture(t, db)

		// a plain index is not the hazard shard_by_object_id creates
		_, err := conn.Client.Database(db).Collection("c1").InsertOne(context.Background(),
			bson.M{"x": 1, "y": 2})
		assert.Equal(t, nil, err, "should be equal")
		_, err = conn.Client.Database(db).Collection("c1").Indexes().CreateOne(context.Background(),
			mongo.IndexModel{Keys: bson.D{{"x", 1}}})
		assert.Equal(t, nil, err, "should be equal")

		assert.Equal(t, nil, extraJobCheckOnce(t, extraJobNamespaces(db, "c1")), "should be equal")
	}

	{
		fmt.Printf("TestExtraJob case %d.\n", nr)
		nr++

		db := unit_test_common.UniqueTestDB("extra_job_ut")
		conn := extraJobFixture(t, db)

		// the _id index is unique but is not what the guard is looking for
		_, err := conn.Client.Database(db).Collection("c1").InsertOne(context.Background(),
			bson.M{"x": 1, "y": 2})
		assert.Equal(t, nil, err, "should be equal")

		assert.Equal(t, nil, extraJobCheckOnce(t, extraJobNamespaces(db, "c1")), "should be equal")
	}

	{
		fmt.Printf("TestExtraJob case %d.\n", nr)
		nr++

		db := unit_test_common.UniqueTestDB("extra_job_ut")
		_ = extraJobFixture(t, db)

		// A missing collection is not a scan failure: the driver returns an
		// empty cursor for NamespaceNotFound.
		assert.NoError(t, extraJobCheckOnce(t, extraJobNamespaces(db, "missing")),
			"missing collections must keep the legacy empty-cursor semantics")
	}
}

func TestExtraJobListIndexesFailureFailsLoud(t *testing.T) {
	utils.InitialLogger("", "", "info", true, 1)
	mt := mtest.New(t, mtest.NewOptions().ClientType(mtest.Mock))

	mt.Run("list index error", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client}
		nsList := []utils.NS{{Database: "db", Collection: "c1"}}
		job := NewCheckUniqueIndexExistsJob(1, []string{"db.c1"},
			[]*utils.MongoSource{{ReplicaName: "replica"}})
		mt.AddMockResponses(mtest.CreateCommandErrorResponse(mtest.CommandError{
			Code: 13, Name: "Unauthorized",
			Message: "not authorized on db to execute command { listIndexes: \"c1\" }",
		}))
		err := job.checkOnce([]*utils.MongoCommunityConn{conn}, nsList)
		require.Error(t, err, "an index scan failure must abort the guard, not skip verification")
		assert.Contains(t, err.Error(), "list indexes")
		assert.Contains(t, err.Error(), "source[replica]")
		assert.Contains(t, err.Error(), "collection[db - c1]")
		assert.Contains(t, err.Error(), "CommandError code=13 name=Unauthorized")
		assert.NotContains(t, err.Error(), "not authorized on db",
			"raw driver message must not be echoed")
	})

	mt.Run("cursor error", func(mt *mtest.T) {
		conn := &utils.MongoCommunityConn{Client: mt.Client}
		nsList := []utils.NS{{Database: "db", Collection: "c1"}}
		job := NewCheckUniqueIndexExistsJob(1, []string{"db.c1"},
			[]*utils.MongoSource{{ReplicaName: "replica"}})
		mt.AddMockResponses(
			mtest.CreateCursorResponse(1, "db.c1", mtest.FirstBatch, bson.D{
				{Key: "v", Value: int32(2)},
				{Key: "key", Value: bson.D{{Key: "_id", Value: int32(1)}}},
				{Key: "name", Value: "_id_"},
			}),
			mtest.CreateCommandErrorResponse(mtest.CommandError{
				Code: 13, Name: "Unauthorized", Message: "getMore failed",
			}),
		)
		err := job.checkOnce([]*utils.MongoCommunityConn{conn}, nsList)
		require.Error(t, err, "cursor iteration errors must not look like a completed scan")
		assert.Contains(t, err.Error(), "list indexes")
		assert.Contains(t, err.Error(), "CommandError code=13 name=Unauthorized")
		assert.NotContains(t, err.Error(), "getMore failed")
	})
}

// innerRun polls for the lifetime of the process, so finding a unique index is the only
// way it can return. That has to stay true: Run() panics on the returned error, and a
// guard that never reports is not a guard.
func TestCheckUniqueIndexExistsJobInnerRunReturnsOnUniqueIndex(t *testing.T) {
	utils.InitialLogger("", "", "info", true, 1)

	db := unit_test_common.UniqueTestDB("extra_job_ut")
	conn := extraJobFixture(t, db)

	_, err := conn.Client.Database(db).Collection("c2").InsertOne(context.Background(),
		bson.M{"x": 1, "y": 2})
	assert.Equal(t, nil, err, "should be equal")
	_, err = conn.Client.Database(db).Collection("c2").Indexes().CreateOne(context.Background(),
		mongo.IndexModel{
			Keys:    bson.D{{"x", 1}},
			Options: options.Index().SetUnique(true),
		})
	assert.Equal(t, nil, err, "should be equal")

	namespaces := extraJobNamespaces(db, "c2")
	job := NewCheckUniqueIndexExistsJob(1, namespaces, extraJobSources())

	err = extraJobInnerRun(t, job)
	assert.NotEqual(t, nil, err, "should be equal")
	assert.Contains(t, err.Error(), "c2", "the error should name the offending collection")
}

// The job exists to abort an unsafe configuration, so an unreachable source has to
// surface as an error. Returning nil left the guard silently disabled for the whole run.
func TestCheckUniqueIndexExistsJobReportsConnectFailure(t *testing.T) {
	utils.InitialLogger("", "", "info", true, 1)

	job := NewCheckUniqueIndexExistsJob(1, extraJobNamespaces("extra_job_ut4", "c1"),
		[]*utils.MongoSource{{URL: "not-a-url", ReplicaName: "replica"}})

	err := extraJobInnerRun(t, job)
	require.Error(t, err, "connect failure must not silently disable the guard")
	assert.Contains(t, err.Error(), "source[replica]", "the error should name the configured replica")
	assert.NotContains(t, err.Error(), "not-a-url", "raw malformed URI must not be echoed")
}

func TestCheckUniqueIndexExistsJobRejectsNilSource(t *testing.T) {
	utils.InitialLogger("", "", "info", true, 1)

	job := NewCheckUniqueIndexExistsJob(1, extraJobNamespaces("extra_job_ut5", "c1"),
		[]*utils.MongoSource{nil})
	err := extraJobInnerRun(t, job)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "source[<mongo-source>]")
}

func TestExtraJobSourceIdentifier(t *testing.T) {
	cases := []struct {
		name   string
		source *utils.MongoSource
		want   string
	}{
		{
			name:   "nil source",
			source: nil,
			want:   "<mongo-source>",
		},
		{
			name:   "replica name preferred over url",
			source: &utils.MongoSource{URL: "mongodb://fakeuser:fakepass@127.0.0.1:27017/admin?authSource=admin", ReplicaName: " replica-a "},
			want:   "replica-a",
		},
		{
			name:   "valid url reduced to host list",
			source: &utils.MongoSource{URL: "mongodb://fakeuser:fakepass@h1:27017,h2:27018/admin?tlsCertificateKeyFile=/secret/key.pem"},
			want:   "mongodb://h1:27017,h2:27018",
		},
		{
			name:   "unescaped special password still keeps host",
			source: &utils.MongoSource{URL: "mongodb://fakeuser:f@kepass@127.0.0.1:27030/admin?replicaSet=rs"},
			want:   "mongodb://127.0.0.1:27030",
		},
		{
			name:   "malformed url becomes placeholder",
			source: &utils.MongoSource{URL: "mongodb://fakeuser:fakepass@bad uri:27017/admin?authMechanismProperties=AWS_SESSION_TOKEN:fakesecret"},
			want:   "<mongo-target>",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, extraJobSourceIdentifier(tc.source))
		})
	}
}

func TestExtraJobConnectErrorKind(t *testing.T) {
	assert.Equal(t, "unknown", extraJobConnectErrorKind(nil))
	assert.Equal(t, "timeout", extraJobConnectErrorKind(context.DeadlineExceeded))
	assert.Equal(t, "canceled", extraJobConnectErrorKind(context.Canceled))
	assert.Equal(t, "CommandError code=13 name=Unauthorized",
		extraJobConnectErrorKind(mongo.CommandError{Code: 13, Name: "Unauthorized"}))
	assert.Equal(t, "*errors.errorString", extraJobConnectErrorKind(fmt.Errorf("boom")))
}

func TestExtraJobRedactsCredentials(t *testing.T) {
	utils.InitialLogger("", "", "info", true, 1)

	const trickyURL = "mongodb://fakeuser:fakepass@" + "127.0.0.1:27017" +
		"/admin?authSource=admin&authMechanismProperties=AWS_SESSION_TOKEN:fakesecret" +
		"&tlsCertificateKeyFile=/secret/key.pem"
	secrets := []string{
		"fakeuser", "fakepass", "fakesecret", "/secret/key.pem",
		"authMechanismProperties", "AWS_SESSION_TOKEN", "tlsCertificateKeyFile",
		"authSource=admin",
	}

	// Connect failure: the driver error must be reduced to its category, and a malformed
	// target must fall back to the placeholder instead of echoing the raw URI.
	job := NewCheckUniqueIndexExistsJob(1, extraJobNamespaces("extra_job_redact", "c1"),
		[]*utils.MongoSource{{URL: "mongodb://fakeuser:fakepass@bad uri:27017/admin?" +
			"authSource=admin&authMechanismProperties=AWS_SESSION_TOKEN:fakesecret" +
			"&tlsCertificateKeyFile=/secret/key.pem"}})
	err := extraJobInnerRun(t, job)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "source[<mongo-target>]")
	for _, secret := range secrets {
		assert.NotContains(t, err.Error(), secret, "connect error leaked %q", secret)
	}

	// Unique-index error: even with a live connection, the source diagnostic must strip
	// credentials/query options and prefer the configured replica name.
	db := unit_test_common.UniqueTestDB("extra_job_ut")
	conn := extraJobFixture(t, db)
	_, err = conn.Client.Database(db).Collection("c2").InsertOne(context.Background(),
		bson.M{"x": 1})
	require.NoError(t, err)
	_, err = conn.Client.Database(db).Collection("c2").Indexes().CreateOne(context.Background(),
		mongo.IndexModel{Keys: bson.D{{"x", 1}}, Options: options.Index().SetUnique(true)})
	require.NoError(t, err)

	namespaces := extraJobNamespaces(db, "c2")
	nsList := []utils.NS{utils.NewNS(namespaces[0])}

	job = NewCheckUniqueIndexExistsJob(1, namespaces, []*utils.MongoSource{{URL: trickyURL}})
	err = job.checkOnce([]*utils.MongoCommunityConn{conn}, nsList)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "source[mongodb://127.0.0.1:27017]")
	for _, secret := range secrets {
		assert.NotContains(t, err.Error(), secret, "unique-index error leaked %q", secret)
	}

	job = NewCheckUniqueIndexExistsJob(1, namespaces,
		[]*utils.MongoSource{{URL: trickyURL, ReplicaName: "replica-a"}})
	err = job.checkOnce([]*utils.MongoCommunityConn{conn}, nsList)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "source[replica-a]")
	for _, secret := range secrets {
		assert.NotContains(t, err.Error(), secret, "replica error leaked %q", secret)
	}
}
