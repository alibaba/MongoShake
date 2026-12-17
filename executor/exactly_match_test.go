package executor

import (
	"go.mongodb.org/mongo-driver/v2/bson"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A BSON null is a legitimate unique-index value. Two nulls must compare equal,
// as the "both of them are null is accept" branch intends; it used to be
// unreachable because reflect.TypeOf(nil).Kind() panicked first.
func TestExactlyMatchNullHandling(t *testing.T) {
	assert.NotPanics(t, func() {
		assert.True(t, ExactlyMatch(nil, nil), "two nulls are equal")
	})
	assert.False(t, ExactlyMatch(nil, "x"))
	assert.False(t, ExactlyMatch("x", nil))
	assert.False(t, ExactlyMatch(nil, int32(1)))
	assert.False(t, ExactlyMatch(int32(1), nil))
}

func TestExactlyMatchKindsAndValues(t *testing.T) {
	assert.True(t, ExactlyMatch("abc", "abc"))
	assert.False(t, ExactlyMatch("abc", "abd"))
	assert.False(t, ExactlyMatch("abc", int32(1)), "different kinds never match")

	assert.True(t, ExactlyMatch(true, true))
	assert.False(t, ExactlyMatch(true, false))

	assert.True(t, ExactlyMatch([]byte{1, 2}, []byte{1, 2}))
	assert.False(t, ExactlyMatch([]byte{1, 2}, []byte{1, 3}))

	assert.True(t, ExactlyMatch(bson.Binary{Data: []byte{9}}, bson.Binary{Data: []byte{9}}))
	assert.False(t, ExactlyMatch(bson.Binary{Data: []byte{9}}, bson.Binary{Data: []byte{8}}))

	ts := bson.Timestamp{T: 100, I: 2}
	assert.True(t, ExactlyMatch(ts, bson.Timestamp{T: 100, I: 2}))
	assert.False(t, ExactlyMatch(ts, bson.Timestamp{T: 100, I: 3}))

	assert.True(t, ExactlyMatch([]interface{}{float64(1), float64(2)}, []interface{}{float64(1), float64(2)}))
	assert.False(t, ExactlyMatch([]interface{}{float64(1), float64(2)}, []interface{}{float64(1)}))
	assert.False(t, ExactlyMatch([]interface{}{float64(1), float64(2)}, []interface{}{float64(2), float64(1)}))

	// Only float64 is compared by value; every other numeric kind falls through
	// to the conservative "treat as equal" default at the end of the function.
	// Pin that so a future change to the numeric arm is a deliberate decision.
	assert.True(t, ExactlyMatch(int32(1), int32(2)))
	assert.True(t, ExactlyMatch(float64(1), float64(1)))
	assert.False(t, ExactlyMatch(float64(1), float64(2)))
}

func TestExactlyMatchBsonM(t *testing.T) {
	assert.True(t, ExactlyMatch(bson.M{"a": "x", "b": "y"}, bson.M{"a": "x", "b": "y"}))
	assert.False(t, ExactlyMatch(bson.M{"a": "x"}, bson.M{"a": "z"}))

	// The unnamed map form still matches callers that build documents by hand.
	assert.True(t, ExactlyMatch(bson.M{"a": "x"}, map[string]interface{}{"a": "x"}))
	assert.False(t, ExactlyMatch(bson.M{"a": "x"}, map[string]interface{}{"a": "z"}))

	// Nested documents recurse.
	assert.True(t, ExactlyMatch(bson.M{"p": bson.M{"city": "hz"}}, bson.M{"p": bson.M{"city": "hz"}}))
	assert.False(t, ExactlyMatch(bson.M{"p": bson.M{"city": "hz"}}, bson.M{"p": bson.M{"city": "bj"}}))

	// Only the first operand's keys are visited: extra second-operand keys are
	// ignored, while a key missing from second fails against nil.
	assert.True(t, ExactlyMatch(bson.M{"a": "x"}, bson.M{"a": "x", "b": "y"}))
	assert.False(t, ExactlyMatch(bson.M{"a": "x", "b": "y"}, bson.M{"a": "x"}))
}
