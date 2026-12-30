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

	w := &KafkaWriter{RemoteAddr: "plain-json-test", PartitionId: 0}
	w.inputChan = []chan *WMessage{make(chan *WMessage, 1)}
	w.outputChan = []chan outputLog{make(chan outputLog, 1)}

	msg := &WMessage{
		TMessage: &TMessage{RawLogs: [][]byte{{1}}},
		ParsedLogs: []*oplog.PartialLog{{
			ParsedLog: oplog.ParsedLog{
				Timestamp: bson.Timestamp{T: 1, I: 2},
				Operation: "u",
				Namespace: "db.coll",
				Object: bson.D{
					{Key: "$v", Value: int32(2)},
					{Key: "diff", Value: bson.D{
						{Key: "u", Value: bson.D{{Key: "phase", Value: int32(1)}}},
					}},
				},
				Query: bson.D{{Key: "_id", Value: int32(42)}},
			},
		}},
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
