package oplog

import (
	"fmt"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// ExtractRawTimestamp reads a BSON timestamp field directly from raw BSON.
func ExtractRawTimestamp(data []byte, field string) (bson.Timestamp, error) {
	t, i, ok := bson.Raw(data).Lookup(field).TimestampOK()
	if !ok {
		return bson.Timestamp{}, fmt.Errorf("timestamp field %q not found", field)
	}
	if t == 0 && i == 0 {
		return bson.Timestamp{}, fmt.Errorf("timestamp field %q is zero", field)
	}
	return bson.Timestamp{T: t, I: i}, nil
}
