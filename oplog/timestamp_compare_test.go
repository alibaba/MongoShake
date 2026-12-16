package oplog

import (
	"go.mongodb.org/mongo-driver/v2/bson"
	"testing"

	"github.com/stretchr/testify/assert"
)

// The batcher's checkpoint boundary logic depends on this ordering contract.
// primitive.CompareTimestamp is gone in driver v2; Timestamp.Compare replaces it.
func TestTimestampCompareContract(t *testing.T) {
	cases := []struct {
		name string
		a, b bson.Timestamp
		want int
	}{
		{"equal", bson.Timestamp{T: 100, I: 5}, bson.Timestamp{T: 100, I: 5}, 0},
		{"same second lower increment", bson.Timestamp{T: 100, I: 1}, bson.Timestamp{T: 100, I: 5}, -1},
		{"same second higher increment", bson.Timestamp{T: 100, I: 9}, bson.Timestamp{T: 100, I: 5}, 1},
		{"earlier second wins over increment", bson.Timestamp{T: 99, I: 99}, bson.Timestamp{T: 100, I: 1}, -1},
		{"later second wins over increment", bson.Timestamp{T: 101, I: 1}, bson.Timestamp{T: 100, I: 99}, 1},
		{"zero versus zero", bson.Timestamp{}, bson.Timestamp{}, 0},
		{"zero versus one", bson.Timestamp{}, bson.Timestamp{T: 0, I: 1}, -1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, c.a.Compare(c.b))
		})
	}
}
