package tunnel

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	conf "github.com/alibaba/MongoShake/v2/collector/configure"
	utils "github.com/alibaba/MongoShake/v2/common"
	"github.com/alibaba/MongoShake/v2/oplog"
)

func TestKafkaWriterPlainJSONPreservesV1Encoding(t *testing.T) {
	origin := conf.Options
	t.Cleanup(func() { conf.Options = origin })
	conf.Options = conf.Configuration{
		TunnelMessage:    utils.VarTunnelMessageJson,
		TunnelJsonFormat: "",
	}

	raw, err := bson.Marshal(bson.D{
		{Key: "ts", Value: bson.Timestamp{T: 1, I: 2}},
		{Key: "v", Value: int32(0)},
		{Key: "op", Value: "u"},
		{Key: "ns", Value: "db.coll"},
		{Key: "o", Value: bson.D{
			{Key: "$v", Value: int32(2)},
			{Key: "diff", Value: bson.D{
				{Key: "u", Value: bson.D{{Key: "phase", Value: int32(1)}}},
			}},
		}},
		{Key: "o2", Value: bson.D{{Key: "_id", Value: int32(42)}}},
	})
	require.NoError(t, err)
	log, err := oplog.ParseRaw(raw)
	require.NoError(t, err)
	require.Nil(t, log.Object, "ParseRaw must keep the update payload lazy")
	require.Nil(t, log.Query, "ParseRaw must keep the query payload lazy")

	w := &KafkaWriter{RemoteAddr: "plain-json-test", PartitionId: 0}
	w.inputChan = []chan *WMessage{make(chan *WMessage, 1)}
	w.outputChan = []chan outputLog{make(chan outputLog, 1)}

	msg := &WMessage{
		TMessage:   &TMessage{RawLogs: [][]byte{{1}}},
		ParsedLogs: []*oplog.PartialLog{log},
	}

	done := make(chan struct{})
	go func() {
		w.encode(0)
		close(done)
	}()
	w.inputChan[0] <- msg
	close(w.inputChan[0])
	out := <-w.outputChan[0]
	<-done

	expected := `{"ts":{"T":1,"I":2},"t":null,"v":0,"op":"u","ns":"db.coll",` +
		`"o":[{"Key":"$v","Value":2},{"Key":"diff","Value":[{"Key":"u","Value":[{"Key":"phase","Value":1}]}]}],` +
		`"o2":[{"Key":"_id","Value":42}]}`
	assert.JSONEq(t, expected, string(out.log))
	assert.Contains(t, string(out.log), `"o2":[{"Key":"_id","Value":42}]`)
	require.True(t, out.isEnd)
}
