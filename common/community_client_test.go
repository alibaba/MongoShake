package utils

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/alibaba/MongoShake/v2/unit_test_common"
)

const (
	testCollection           = "test"
	testTimeSeriesCollection = "weather"
)

func TestCommonFunctions(t *testing.T) {
	var nr int

	_ = InitialLogger("", "", "debug", true, 1)

	targetURL := unit_test_common.RequireTestUrl(t)
	dbName := unit_test_common.UniqueTestDB("common_functions")
	collName := dbName + "_col"
	tsCollName := dbName + "_ts"
	sentinelDB := unit_test_common.UniqueTestDB("common_functions_sentinel")

	// Clean up only the databases this test created. Never enumerate and drop
	// unrelated databases on a server the test happens to point at.
	t.Cleanup(func() {
		conn, err := NewMongoCommunityConn(targetURL, VarMongoConnectModePrimary, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault, "")
		if err != nil {
			return
		}
		_ = conn.Client.Database(dbName).Drop(context.Background())
		_ = conn.Client.Database(sentinelDB).Drop(context.Background())
		conn.Close()
	})

	// Sentinel database that must survive the whole test run: it catches a
	// regression to the old enumerate-and-drop-everything cleanup.
	sentinelConn, err := NewMongoCommunityConn(targetURL, VarMongoConnectModePrimary, true,
		ReadWriteConcernDefault, ReadWriteConcernDefault, "")
	require.NoError(t, err)
	defer sentinelConn.Close()
	_, err = sentinelConn.Client.Database(sentinelDB).Collection("keep").InsertOne(
		context.Background(), bson.D{{"x", 1}})
	require.NoError(t, err)

	{
		fmt.Printf("TestCommonFunctions case %d.\n", nr)
		nr++

		conn, err := NewMongoCommunityConn(targetURL, VarMongoConnectModeSecondaryPreferred, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault, "")
		require.NoError(t, err)
		defer conn.Close()

		ok, err := GetAndCompareVersion(conn, "3.4.0", "")
		assert.Equal(t, err, nil, "")
		assert.Equal(t, ok, true, "")
	}

	{
		fmt.Printf("TestCommonFunctions case %d.\n", nr)
		nr++

		conn, err := NewMongoCommunityConn(targetURL, VarMongoConnectModeSecondaryPreferred, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault, "")
		require.NoError(t, err)

		ok := conn.IsGood()
		assert.Equal(t, ok, true, "")

		ok = conn.HasOplogNs(bson.M{"type": "collection"})
		assert.Equal(t, ok, true, "")

		name := conn.AcquireReplicaSetName()
		fmt.Printf("ReplicaSetName:%v\n", name)
		assert.NotEqual(t, name, nil, "")

		uniqueOk := conn.HasUniqueIndex(bson.M{"name": collName})
		assert.Equal(t, uniqueOk, false, "")

		_, err = conn.Client.Database(dbName).Collection(collName).InsertOne(context.Background(),
			bson.D{{"x", 11}, {"y", 12}})
		assert.Equal(t, err, nil, "")
		_, err = conn.Client.Database(dbName).Collection(collName).InsertOne(context.Background(),
			bson.D{{"x", 21}, {"y", 22}})
		assert.Equal(t, err, nil, "")

		// create unique index
		indexOptions := options.Index().SetUnique(true)
		str, err := conn.Client.Database(dbName).Collection(collName).Indexes().CreateOne(
			context.Background(),
			mongo.IndexModel{
				Keys:    bson.D{{"x", 1}},
				Options: indexOptions,
			})
		assert.Equal(t, err, nil, "")
		fmt.Printf("Create index:%v\n", str)

		uniqueOk = conn.HasUniqueIndex(bson.M{"name": collName})
		assert.Equal(t, uniqueOk, true, "")
		conn.Close()
	}

	{
		fmt.Printf("TestCommonFunctions case %d.\n", nr)
		nr++

		conn, err := NewMongoCommunityConn(targetURL, VarMongoConnectModeSecondaryPreferred, true,
			ReadWriteConcernDefault, ReadWriteConcernDefault, "")
		require.NoError(t, err)

		err = conn.Client.Database(dbName).Drop(context.Background())
		assert.Equal(t, err, nil, "")

		// create normal collection
		_, err = conn.Client.Database(dbName).Collection(collName).InsertOne(context.Background(),
			bson.D{{"x", 11}, {"y", 12}})
		assert.Equal(t, err, nil, "")

		result := conn.IsTimeSeriesCollection(dbName, collName)
		assert.Equal(t, result, false, "")

		// create time series collection tsCollName
		cco := options.CreateCollection()
		tso := options.TimeSeries()
		tso.SetTimeField("ts")
		tso.SetMetaField("meta")
		tso.SetGranularity("seconds")
		cco.SetTimeSeriesOptions(tso)
		err = conn.Client.Database(dbName).CreateCollection(context.Background(), tsCollName, cco)
		assert.Equal(t, err, nil, "")

		result = conn.IsTimeSeriesCollection(dbName, tsCollName)
		assert.Equal(t, result, true, "")

		err = conn.Client.Database(dbName).Drop(context.Background())
		assert.Equal(t, err, nil, "")

		conn.Close()
	}

	names, err := sentinelConn.Client.ListDatabaseNames(context.Background(), bson.M{"name": sentinelDB})
	require.NoError(t, err)
	assert.Contains(t, names, sentinelDB, "test must not drop unrelated databases")
}

func TestEncodeMongoURI(t *testing.T) {
	tests := []struct {
		input    string
		expected string
		err      string
	}{
		{
			input:    "mongodb://root:password001@localhost:27017/admin",
			expected: "mongodb://root:password001@localhost:27017/admin",
			err:      "",
		},
		{
			input:    "mongodb://root:1234@abcd@localhost:27017/admin",
			expected: "mongodb://root:1234%40abcd@localhost:27017/admin",
			err:      "",
		},
		{
			input:    "mongodb://root:dUM3!k&TdofokP0yl1@dds-xxx1.mongodb.rds.aliyuncs.com:3717,dds-xxx2.mongodb.rds.aliyuncs.com:3717",
			expected: "mongodb://root:dUM3%21k&TdofokP0yl1@dds-xxx1.mongodb.rds.aliyuncs.com:3717,dds-xxx2.mongodb.rds.aliyuncs.com:3717",
			err:      "",
		},
		{
			input:    "mongodb://root_special_char:MongoDB@%()!#&-=@localhost:27017/admin",
			expected: "mongodb://root_special_char:MongoDB%40%25%28%29%21%23&-=@localhost:27017/admin",
			err:      "",
		},
		{
			input:    "mongodb://root_special_char1:~!@#$^&*()_-=@localhost:27017/admin",
			expected: "mongodb://root_special_char1:~%21%40%23$%5E&%2A%28%29_-=@localhost:27017/admin",
			err:      "",
		},
		{
			input:    "mongodb://user:pass@localhost/db",
			expected: "mongodb://user:pass@localhost/db",
			err:      "",
		},
		{
			input:    "mongodb://user:pass:@localhost/db",
			expected: "mongodb://user:pass%3A@localhost/db",
			err:      "",
		},
		{
			input:    "mongodb://user:passwd@localhost:27017",
			expected: "mongodb://user:passwd@localhost:27017",
			err:      "",
		},
		{
			input:    "mongodb://localhost:27017,localhost:27018",
			expected: "mongodb://localhost:27017,localhost:27018",
			err:      "",
		},
		{
			input:    "mongodb://user:pass@h1:27017,h2:27017/admin?replicaSet=rs0&authSource=admin",
			expected: "mongodb://user:pass@h1:27017,h2:27017/admin?replicaSet=rs0&authSource=admin",
			err:      "",
		},
		{
			input:    "mongodb://user:p@ss?@localhost:27017/?directConnection=true",
			expected: "mongodb://user:p%40ss%3F@localhost:27017/?directConnection=true",
			err:      "",
		},
		{
			input:    "mongodb://user:pass@localhost:27017?directConnection=true",
			expected: "mongodb://user:pass@localhost:27017?directConnection=true",
			err:      "",
		},
		{
			input: "invalid://user:pass@host/db",
			err:   "unsupported scheme: invalid",
		},
		{
			input: "mongodb://user@host/db",
			err:   "missing ':' in username:password",
		},
		{
			input: "mongodb://:@host/db",
			err:   "missing username or password in username:password",
		},
	}

	for _, tt := range tests {
		encoded, err := EncodeMongoURI(tt.input)
		if tt.err != "" {
			if err == nil || err.Error() != tt.err {
				t.Errorf("expected error %q for %q, got %v", tt.err, tt.input, err)
			}
		} else {
			if encoded != tt.expected {
				t.Errorf("expected %q for %q, got %q", tt.expected, tt.input, encoded)
			}
		}
	}
}
