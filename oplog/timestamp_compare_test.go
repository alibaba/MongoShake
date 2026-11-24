package oplog

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/bson/primitive"
)

// The batcher's checkpoint boundary logic depends on this ordering contract.
// primitive.CompareTimestamp is gone in driver v2; Timestamp.Compare replaces it.
func TestTimestampCompareContract(t *testing.T) {
	cases := []struct {
		name string
		a, b primitive.Timestamp
		want int
	}{
		{"equal", primitive.Timestamp{T: 100, I: 5}, primitive.Timestamp{T: 100, I: 5}, 0},
		{"same second lower increment", primitive.Timestamp{T: 100, I: 1}, primitive.Timestamp{T: 100, I: 5}, -1},
		{"same second higher increment", primitive.Timestamp{T: 100, I: 9}, primitive.Timestamp{T: 100, I: 5}, 1},
		{"earlier second wins over increment", primitive.Timestamp{T: 99, I: 99}, primitive.Timestamp{T: 100, I: 1}, -1},
		{"later second wins over increment", primitive.Timestamp{T: 101, I: 1}, primitive.Timestamp{T: 100, I: 99}, 1},
		{"zero versus zero", primitive.Timestamp{}, primitive.Timestamp{}, 0},
		{"zero versus one", primitive.Timestamp{}, primitive.Timestamp{T: 0, I: 1}, -1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			assert.Equal(t, c.want, c.a.Compare(c.b))
			assert.Equal(t, c.want, primitive.CompareTimestamp(c.a, c.b),
				"the deprecated free function must agree with the method")
		})
	}
}
