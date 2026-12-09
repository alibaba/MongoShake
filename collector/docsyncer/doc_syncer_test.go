package docsyncer

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	"github.com/alibaba/MongoShake/v2/collector/filter"
	"github.com/alibaba/MongoShake/v2/collector/transform"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
	"github.com/alibaba/MongoShake/v2/sharding"
	"github.com/alibaba/MongoShake/v2/unit_test_common"
)

var (
	testMongoAddress = unit_test_common.TestUrl
)

const (
	testDb         = "test_db"
	testCollection = "test_coll"
)

var (
	testNs = strings.Join([]string{testDb, testCollection}, ".")
)

func marshalData(input []bson.D) []*bson.Raw {
	output := make([]*bson.Raw, 0, len(input))
	for _, ele := range input {
		if data, err := bson.Marshal(ele); err != nil {
			return nil
		} else {
			var dataRaw bson.Raw
			dataRaw = data[:]
			output = append(output, &dataRaw)
		}
	}
	return output
}

func fetchAllDocument(conn *utils.MongoCommunityConn) ([]bson.D, error) {
	return unit_test_common.FetchAllDocumentBsonD(conn.Client, testDb, testCollection, nil)
}

func TestDbSync(t *testing.T) {
	// test doSync

	utils.InitialLogger("", "", "debug", true, 1)
	conf.Options.LogLevel = "debug"

	conn, err := utils.NewMongoCommunityConn(testMongoAddress, utils.VarMongoConnectModePrimary, false,
		utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, "")
	assert.Equal(t, nil, err, "should be equal")

	// init DocExecutor, ignore DBSyncer here
	var meaningless int64 = 0
	de := NewDocExecutor(0, &CollectionExecutor{
		ns: utils.NS{Database: testDb, Collection: testCollection},
	}, conn, &DBSyncer{
		qos: utils.StartQoS(0, 1, &meaningless),
	})
	assert.NotEqual(t, nil, de.syncer, "should be equal")
	assert.NotEqual(t, nil, de.syncer.qos, "should be equal")

	var nr int

	// test "full_sync.executor.insert_on_dup_update"
	{
		fmt.Printf("TestDbSync case %d.\n", nr)
		nr++

		// drop db
		err := conn.Client.Database(testDb).Drop(nil)
		assert.Equal(t, nil, err, "should be equal")

		input := []bson.D{
			{
				{"_id", 1},
				{"x", 1},
			},
			{
				{"_id", 2},
				{"x", 2},
			},
		}

		inputMarshal := marshalData(input)
		assert.NotEqual(t, nil, inputMarshal, "should be equal")

		err = de.doSync(inputMarshal)
		assert.Equal(t, nil, err, "should be equal")

		// fetch result
		output, err := fetchAllDocument(conn)
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, 2, len(output), "should be equal")
		for _, ele := range output {
			var idVal, xVal int32
			if ele[0].Key == "_id" {
				idVal = ele[0].Value.(int32)
				xVal = ele[1].Value.(int32)
			} else {
				idVal = ele[1].Value.(int32)
				xVal = ele[0].Value.(int32)
			}

			assert.Equal(t, xVal, idVal, "should be equal")
		}

		/*------------------------------------------------------------*/

		// insert duplicate document
		input = []bson.D{
			{
				{"_id", 3},
				{"x", 3},
			},
			{
				{"_id", 2},
				{"x", 20},
			},
			{
				{"_id", 4},
				{"x", 4},
			},
		}

		inputMarshal = marshalData(input)
		assert.NotEqual(t, nil, inputMarshal, "should be equal")

		err = de.doSync(inputMarshal)
		fmt.Println(err)
		assert.NotEqual(t, nil, err, "should be equal")

		conf.Options.FullSyncExecutorInsertOnDupUpdate = true
		err = de.doSync(inputMarshal)
		assert.Equal(t, nil, err, "should be equal")

		// fetch result
		output, err = fetchAllDocument(conn)
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, 4, len(output), "should be equal")
		for _, ele := range output {
			var idVal, xVal int32
			if ele[0].Key == "_id" {
				idVal = ele[0].Value.(int32)
				xVal = ele[1].Value.(int32)
			} else {
				idVal = ele[1].Value.(int32)
				xVal = ele[0].Value.(int32)
			}

			if idVal != 2 {
				assert.Equal(t, xVal, idVal, "should be equal")
			} else {
				assert.Equal(t, int32(20), xVal, "should be equal")
			}
		}
	}

	// test "full_sync.executor.filter.orphan_document"
	{
		fmt.Printf("TestDbSync case %d.\n", nr)
		nr++

		// set orphan filter
		of := filter.NewOrphanFilter("test-replica", sharding.DBChunkMap{
			fmt.Sprintf("%s.%s", testDb, testCollection): &sharding.ShardCollection{
				Chunks: []*sharding.ChunkRange{
					{
						Mins: []interface{}{
							1,
						},
						Maxs: []interface{}{
							10,
						},
					},
					{
						Mins: []interface{}{
							50,
						},
						Maxs: []interface{}{
							100,
						},
					},
				},
				Keys:       []string{"x"},
				ShardTypes: []string{sharding.RangedShard},
			},
		})
		dbSyncer := &DBSyncer{
			orphanFilter: of,
			qos:          utils.StartQoS(0, 1, &meaningless),
		}
		de.syncer = dbSyncer

		// drop db
		err := conn.Client.Database(testDb).Drop(nil)
		assert.Equal(t, nil, err, "should be equal")

		input := []bson.D{
			{
				{"_id", 1},
				{"x", 1},
			},
			{
				{"_id", 11},
				{"x", 11},
			},
			{
				{"_id", 4},
				{"x", 4},
			},
		}

		inputMarshal := marshalData(input)
		assert.NotEqual(t, nil, inputMarshal, "should be equal")

		err = de.doSync(inputMarshal)
		assert.Equal(t, nil, err, "should be equal")

		// fetch result
		output, err := fetchAllDocument(conn)
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, 3, len(output), "should be equal")
		for _, ele := range output {
			var idVal, xVal int32
			if ele[0].Key == "_id" {
				idVal = ele[0].Value.(int32)
				xVal = ele[1].Value.(int32)
			} else {
				idVal = ele[1].Value.(int32)
				xVal = ele[0].Value.(int32)
			}

			assert.Equal(t, xVal, idVal, "should be equal")
		}

		/*------------------------------------------------------------*/

		conf.Options.FullSyncExecutorInsertOnDupUpdate = false
		conf.Options.FullSyncExecutorFilterOrphanDocument = true
		conf.Options.MongoUrls = []string{"xx0", "xx1"} // meaningless but only for judge
		input = []bson.D{
			{
				{"_id", 7},
				{"x", 7},
			},
			{
				{"_id", 11},
				{"x", 12},
			},
			{
				{"_id", 6},
				{"x", 6},
			},
		}

		inputMarshal = marshalData(input)
		assert.NotEqual(t, nil, inputMarshal, "should be equal")

		err = de.doSync(inputMarshal)
		assert.Equal(t, nil, err, "should be equal")

		// fetch result
		output, err = fetchAllDocument(conn)
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, 5, len(output), "should be equal")
		for _, ele := range output {
			var idVal, xVal int32
			if ele[0].Key == "_id" {
				idVal = ele[0].Value.(int32)
				xVal = ele[1].Value.(int32)
			} else {
				idVal = ele[1].Value.(int32)
				xVal = ele[0].Value.(int32)
			}

			assert.Equal(t, xVal, idVal, "should be equal")
		}
	}
}

func TestStartDropDestCollection(t *testing.T) {
	// test StartDropDestCollection

	var nr int

	// test drop
	{
		fmt.Printf("TestStartDropDestCollection case %d.\n", nr)
		nr++

		conn, err := utils.NewMongoCommunityConn(testMongoAddress, utils.VarMongoConnectModePrimary, true,
			utils.ReadWriteConcernDefault, utils.ReadWriteConcernMajority, "")
		assert.Equal(t, nil, err, "should be equal")

		// drop old db
		err = conn.Client.Database("test").Drop(nil)
		assert.Equal(t, nil, err, "should be equal")

		// create test.c1
		_, err = conn.Client.Database("test").Collection("c1").
			InsertOne(nil, bson.D{{"c", 1}})
		assert.Equal(t, nil, err, "should be equal")

		// create test.c2
		_, err = conn.Client.Database("test").Collection("c2").
			InsertOne(nil, bson.D{{"c", 1}})
		assert.Equal(t, nil, err, "should be equal")

		// create test2.c3
		_, err = conn.Client.Database("test").Collection("c3").
			InsertOne(nil, bson.D{{"c", 1}})
		assert.Equal(t, nil, err, "should be equal")

		nsSet := map[utils.NS]struct{}{}
		nsSet[utils.NS{Database: "test", Collection: "c1"}] = struct{}{}
		nsSet[utils.NS{Database: "test", Collection: "c4"}] = struct{}{}
		nsSet[utils.NS{Database: "test", Collection: "c5"}] = struct{}{}

		conf.Options.FullSyncCollectionDrop = true
		nsTrans := transform.NewNamespaceTransform([]string{"test.c4:test.c3"})

		err = StartDropDestCollection(nsSet, conn, nsTrans)
		assert.Equal(t, nil, err, "should be equal")

		list, err := conn.Client.Database("test").ListCollectionNames(nil, bson.M{"type": "collection"})
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, 1, len(list), "should be equal")
		assert.Equal(t, "c2", list[0], "should be equal")

	}

	// test no drop
	{
		fmt.Printf("TestStartDropDestCollection case %d.\n", nr)
		nr++

		conn, err := utils.NewMongoCommunityConn(testMongoAddress, utils.VarMongoConnectModePrimary, true,
			utils.ReadWriteConcernDefault, utils.ReadWriteConcernMajority, "")
		assert.Equal(t, nil, err, "should be equal")

		// drop old db
		err = conn.Client.Database("test").Drop(nil)
		assert.Equal(t, nil, err, "should be equal")

		// create test.c1
		_, err = conn.Client.Database("test").Collection("c1").
			InsertOne(nil, bson.D{{"c", 1}})
		assert.Equal(t, nil, err, "should be equal")

		// create test.c2
		_, err = conn.Client.Database("test").Collection("c2").
			InsertOne(nil, bson.D{{"c", 1}})
		assert.Equal(t, nil, err, "should be equal")

		// create test2.c3
		_, err = conn.Client.Database("test").Collection("c3").
			InsertOne(nil, bson.D{{"c", 1}})
		assert.Equal(t, nil, err, "should be equal")

		nsSet := map[utils.NS]struct{}{}
		nsSet[utils.NS{Database: "test", Collection: "c1"}] = struct{}{}
		nsSet[utils.NS{Database: "test", Collection: "c4"}] = struct{}{}
		nsSet[utils.NS{Database: "test", Collection: "c5"}] = struct{}{}

		conf.Options.FullSyncCollectionDrop = false
		nsTrans := transform.NewNamespaceTransform([]string{"test.c4:test.c3"})

		err = StartDropDestCollection(nsSet, conn, nsTrans)
		assert.Equal(t, nil, err, "should be equal")

		list, err := conn.Client.Database("test").ListCollectionNames(nil, bson.M{"type": "collection"})
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, 3, len(list), "should be equal")
		sort.Strings(list)
		assert.Equal(t, "c1", list[0], "should be equal")
		assert.Equal(t, "c2", list[1], "should be equal")
		assert.Equal(t, "c3", list[2], "should be equal")
	}
}

func TestStartIndexSync(t *testing.T) {
	// test StartIndexSync

	var nr int

	utils.InitialLogger("", "", "info", true, 1)

	// test drop
	{
		fmt.Printf("TestStartIndexSync case %d.\n", nr)
		nr++

		conf.Options.FullSyncReaderCollectionParallel = 4

		conn, err := utils.NewMongoCommunityConn(testMongoAddress, utils.VarMongoConnectModeSecondaryPreferred, true,
			utils.ReadWriteConcernLocal, utils.ReadWriteConcernDefault, "")
		assert.Equal(t, nil, err, "should be equal")

		// drop old db
		err = conn.Client.Database("test_db").Drop(nil)
		assert.Equal(t, nil, err, "should be equal")

		indexInput := []bson.D{
			{
				{"key", bson.D{{"_id", int32(1)}}},
				{"name", "_id_"},
			},
			{
				{"key", bson.D{{"hello", "hashed"}}},
				{"name", "hello_hashed"},
			},
			{
				{"key", bson.D{
					{"x", int32(1)},
					{"y", int32(1)},
				}},
				{"name", "x_1_y_1"},
			},
			{
				{"key", bson.D{{"z", int32(1)}}},
				{"name", "z_1"},
			},
		}
		indexMap := map[utils.NS][]bson.D{
			utils.NS{"test_db", "test_coll"}: indexInput,
		}
		err = StartIndexSync(indexMap, testMongoAddress, nil, true)
		assert.Equal(t, nil, err, "should be equal")

		cursor, err := conn.Client.Database("test_db").Collection("test_coll").Indexes().List(nil)
		assert.Equal(t, nil, err, "should be equal")

		indexes := make([]bson.D, 0)

		cursor.All(nil, &indexes)
		assert.Equal(t, nil, err, "should be equal")
		assert.Equal(t, len(indexes), len(indexInput), "should be equal")
		isEqual(indexInput, indexes, t)
	}

	// serverless deprecate
	// {
	//	fmt.Printf("TestStartIndexSync case %d.\n", nr)
	//	nr++
	//
	//	conf.Options.FullSyncReaderCollectionParallel = 4
	//
	//	conn, err := utils.NewMongoCommunityConn(testMongoAddressServerless, utils.VarMongoConnectModePrimary, true,
	//		utils.ReadWriteConcernLocal, utils.ReadWriteConcernDefault, "")
	//	assert.Equal(t, nil, err, "should be equal")
	//
	//	// drop old db
	//	err = conn.Client.Database("test_db").Drop(nil)
	//	assert.Equal(t, nil, err, "should be equal")
	//
	//	indexInput := []bson.M{
	//		{
	//			"key": bson.M{
	//				"_id": int32(1),
	//			},
	//			"name": "_id_",
	//			//"ns":   "test_db.test_coll",
	//		},
	//		{
	//			"key": bson.M{
	//				"hello": "hashed",
	//			},
	//			"name": "hello_hashed",
	//			//"ns":   "test_db.test_coll",
	//		},
	//		{
	//			"key": bson.M{
	//				"x": int32(1),
	//				"y": int32(1),
	//			},
	//			"name": "x_1_y_1",
	//			//"ns":   "test_db.test_coll",
	//		},
	//		{
	//			"key": bson.M{
	//				"z": int32(1),
	//			},
	//			"name": "z_1",
	//			//"ns":   "test_db.test_coll",
	//		},
	//	}
	//	indexMap := map[utils.NS][]bson.M{
	//		utils.NS{"test_db", "test_coll"}: indexInput,
	//	}
	//	err = StartIndexSync(indexMap, testMongoAddressServerless, nil, true)
	//	assert.Equal(t, nil, err, "should be equal")
	//
	//	cursor, err := conn.Client.Database("test_db").Collection("test_coll").Indexes().List(nil)
	//	assert.Equal(t, nil, err, "should be equal")
	//
	//	indexes := make([]bson.M, 0)
	//
	//	cursor.All(nil, &indexes)
	//	assert.Equal(t, nil, err, "should be equal")
	//	assert.Equal(t, len(indexes), len(indexInput), "should be equal")
	//	assert.Equal(t, isEqual(indexInput, indexes), true, "should be equal")
	// }
}

func isEqual(x, y []bson.D, t *testing.T) {
	assert.Equal(t, len(x), len(y), "should be equal")

	for i := 0; i < len(x); i += 1 {
		xKey := oplog.GetKey(x[i], "key")
		yKey := oplog.GetKey(y[i], "key")
		xName := oplog.GetKey(x[i], "name")
		yName := oplog.GetKey(y[i], "name")

		assert.Equal(t, xKey, yKey, "should be equal")
		assert.Equal(t, xName, yName, "should be equal")
	}
}

// TestCheckIndexKeyTypeConsistency tests the type consistency check for parallel split.
func TestCheckIndexKeyTypeConsistency(t *testing.T) {
	utils.InitialLogger("", "", "debug", true, 1)
	conf.Options.LogLevel = "debug"
	conf.Options.MongoConnectMode = utils.VarMongoConnectModePrimary
	conf.Options.FullSyncReaderParallelIndex = "_id"
	conf.Options.FullSyncReaderParallelThread = 4 // enable parallel

	conn, err := utils.NewMongoCommunityConn(testMongoAddress, utils.VarMongoConnectModePrimary, false,
		utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, "")
	assert.Equal(t, nil, err, "should be equal")

	db := "test_type_check"
	coll := "test_type_coll"

	// cleanup
	conn.Client.Database(db).Collection(coll).Drop(nil)

	type testCase struct {
		name     string
		docs     []interface{}
		expected bool // true = consistent (parallel safe)
	}

	cases := []testCase{
		{
			name:     "empty collection",
			docs:     nil,
			expected: true,
		},
		{
			name:     "single document",
			docs:     []interface{}{bson.D{{"_id", 1}}},
			expected: true,
		},
		{
			name: "all ObjectId",
			docs: []interface{}{
				bson.D{{"_id", "aaa"}}, // use string here; we test ObjectId below
				bson.D{{"_id", "bbb"}},
				bson.D{{"_id", "ccc"}},
			},
			expected: true,
		},
		{
			name: "all int (same numeric type)",
			docs: []interface{}{
				bson.D{{"_id", int32(1)}},
				bson.D{{"_id", int32(2)}},
				bson.D{{"_id", int32(3)}},
			},
			expected: true,
		},
		{
			name: "mixed numeric types (int32 + int64) - should be safe",
			docs: []interface{}{
				bson.D{{"_id", int32(1)}},
				bson.D{{"_id", int64(999999999999)}},
			},
			expected: true,
		},
		{
			name: "mixed numeric types (int32 + double) - should be safe",
			docs: []interface{}{
				bson.D{{"_id", int32(1)}},
				bson.D{{"_id", float64(3.14)}},
			},
			expected: true,
		},
		{
			name: "mixed types: int + string - should fail",
			docs: []interface{}{
				bson.D{{"_id", int32(1)}},
				bson.D{{"_id", "abc"}},
			},
			expected: false,
		},
		{
			name: "mixed types: int + ObjectId - should fail",
			docs: []interface{}{
				bson.D{{"_id", int32(1)}},
				bson.D{{"_id", primitive.NewObjectID()}},
			},
			expected: false,
		},
		{
			name: "mixed types: string + ObjectId - should fail",
			docs: []interface{}{
				bson.D{{"_id", "hello"}},
				bson.D{{"_id", primitive.NewObjectID()}},
			},
			expected: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// drop and re-insert
			conn.Client.Database(db).Collection(coll).Drop(nil)
			if len(tc.docs) > 0 {
				_, err := conn.Client.Database(db).Collection(coll).InsertMany(nil, tc.docs)
				assert.Equal(t, nil, err, "insert should succeed")
			}

			// create a DocumentSplitter manually (don't call NewDocumentSplitter which runs splitVector)
			ds := &DocumentSplitter{
				src:    testMongoAddress,
				ns:     utils.NS{Database: db, Collection: coll},
				client: conn,
			}

			result := ds.checkIndexKeyTypeConsistency()
			assert.Equal(t, tc.expected, result, tc.name)
		})
	}

	// cleanup
	conn.Client.Database(db).Collection(coll).Drop(nil)
}

func TestStartIndexSyncFieldWhitelist(t *testing.T) {
	conn, err := utils.NewMongoCommunityConn(testMongoAddress, utils.VarMongoConnectModeStandalone, true,
		utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, "")
	if err != nil {
		t.Skipf("no live mongo at %s: %v", testMongoAddress, err)
	}
	defer conn.Close()

	const db, coll = "ff_idx_test", "c1"
	ctx := context.Background()
	c := conn.Client.Database(db).Collection(coll)
	_ = c.Drop(ctx)
	defer func() { _ = c.Drop(ctx) }()

	origin := conf.Options
	defer func() { conf.Options = origin }()
	conf.Options.FullSyncReaderCollectionParallel = 2
	conf.Options.FullSyncFieldWhitelistMap = map[string]map[string]struct{}{
		"ff_idx_test.c1": {"a": {}},
	}

	indexMap := map[utils.NS][]bson.D{
		{Database: db, Collection: coll}: {
			{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}, {Key: "name", Value: "_id_"}},
			{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "name", Value: "a_1"}},
			{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "secret", Value: 1}}}, {Key: "name", Value: "secret_1"}},
			{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "a", Value: 1}, {Key: "secret", Value: 1}}}, {Key: "name", Value: "a_1_secret_1"}},
		},
	}

	assert.NoError(t, StartIndexSync(indexMap, testMongoAddress, nil, false))

	names := map[string]bool{}
	cur, err := c.Indexes().List(ctx)
	assert.NoError(t, err)
	var specs []bson.M
	assert.NoError(t, cur.All(ctx, &specs))
	for _, s := range specs {
		if n, ok := s["name"].(string); ok {
			names[n] = true
		}
	}
	assert.True(t, names["a_1"], "covered index should be created")
	assert.False(t, names["secret_1"], "non-covered single index should be skipped")
	assert.False(t, names["a_1_secret_1"], "compound with non-covered field should be skipped")
}

func TestStartIndexSyncFieldBlacklist(t *testing.T) {
	conn, err := utils.NewMongoCommunityConn(testMongoAddress, utils.VarMongoConnectModeStandalone, true,
		utils.ReadWriteConcernDefault, utils.ReadWriteConcernDefault, "")
	if err != nil {
		t.Skipf("no live mongo at %s: %v", testMongoAddress, err)
	}
	defer conn.Close()

	const db, coll = "fb_idx_test", "c1"
	ctx := context.Background()
	c := conn.Client.Database(db).Collection(coll)
	_ = c.Drop(ctx)
	defer func() { _ = c.Drop(ctx) }()

	origin := conf.Options
	defer func() { conf.Options = origin }()
	conf.Options.FullSyncReaderCollectionParallel = 2
	conf.Options.FullSyncFieldBlacklistMap = map[string]map[string]struct{}{
		"fb_idx_test.c1": {"secret": {}, "_ftsx": {}, "lang": {}},
	}

	indexMap := map[utils.NS][]bson.D{
		{Database: db, Collection: coll}: {
			{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}, {Key: "name", Value: "_id_"}},
			{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "name", Value: "a_1"}},
			{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "secret", Value: 1}}}, {Key: "name", Value: "secret_1"}},
			{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "a", Value: 1}, {Key: "secret", Value: 1}}}, {Key: "name", Value: "a_1_secret_1"}},
			// text index: real field lives in weights, not key (review #1066 P2)
			{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "_fts", Value: "text"}, {Key: "_ftsx", Value: 1}}},
				{Key: "weights", Value: bson.D{{Key: "secret", Value: 1}}}, {Key: "name", Value: "secret_text"}},
			// partial unique index whose predicate references the blacklisted field (review #1066 P1)
			{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "unique", Value: true},
				{Key: "partialFilterExpression", Value: bson.D{{Key: "secret", Value: nil}}}, {Key: "name", Value: "partial_unique_secret"}},
			// ordinary unique index on _ftsx (a real field, not a text pseudo-key) (review #1066 round2 P1)
			{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "_ftsx", Value: 1}}}, {Key: "unique", Value: true}, {Key: "name", Value: "ordinary_ftsx"}},
			// text index whose language_override field is blacklisted (review #1066 round2 P2)
			{{Key: "v", Value: 2}, {Key: "key", Value: bson.D{{Key: "_fts", Value: "text"}, {Key: "_ftsx", Value: 1}}},
				{Key: "weights", Value: bson.D{{Key: "a", Value: 1}}}, {Key: "language_override", Value: "lang"}, {Key: "name", Value: "lang_text"}},
		},
	}

	assert.NoError(t, StartIndexSync(indexMap, testMongoAddress, nil, false))

	names := map[string]bool{}
	cur, err := c.Indexes().List(ctx)
	assert.NoError(t, err)
	var specs []bson.M
	assert.NoError(t, cur.All(ctx, &specs))
	for _, s := range specs {
		if n, ok := s["name"].(string); ok {
			names[n] = true
		}
	}
	assert.True(t, names["a_1"], "index without blacklisted field should be created")
	assert.False(t, names["secret_1"], "blacklisted single-field index should be skipped")
	assert.False(t, names["a_1_secret_1"], "compound with blacklisted field should be skipped")
	assert.False(t, names["secret_text"], "text index weighting a blacklisted field should be skipped")
	assert.False(t, names["partial_unique_secret"], "partial unique index predicate on blacklisted field should be skipped")
	assert.False(t, names["ordinary_ftsx"], "ordinary unique index on blacklisted _ftsx should be skipped")
	assert.False(t, names["lang_text"], "text index with blacklisted language_override field should be skipped")
}
