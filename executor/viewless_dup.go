package executor

import (
	"reflect"

	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/alibaba/MongoShake/v2/oplog"
)

// dupDocEqual reports whether two BSON documents carry the same field values,
// ignoring field order at every nesting level.
func dupDocEqual(existing, incoming interface{}) bool {
	return reflect.DeepEqual(canonicalDoc(existing), canonicalDoc(incoming))
}

func canonicalDoc(v interface{}) interface{} {
	switch doc := v.(type) {
	case bson.D:
		m := make(map[string]interface{}, len(doc))
		for _, e := range doc {
			m[e.Key] = canonicalDoc(e.Value)
		}
		return m
	case bson.M:
		return canonicalMap(doc)
	case map[string]interface{}:
		return canonicalMap(doc)
	case bson.A:
		return canonicalSlice(doc)
	case []interface{}:
		return canonicalSlice(doc)
	case bson.Raw:
		var d bson.D
		if err := bson.Unmarshal(doc, &d); err == nil {
			return canonicalDoc(d)
		}
		return doc
	default:
		return v
	}
}

func canonicalMap(src map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(src))
	for k, v := range src {
		out[k] = canonicalDoc(v)
	}
	return out
}

func canonicalSlice(src []interface{}) []interface{} {
	out := make([]interface{}, len(src))
	for i, v := range src {
		out[i] = canonicalDoc(v)
	}
	return out
}

// materializedLogObject decodes the lazy CRUD payload before rawData replay.
func materializedLogObject(pLog *oplog.PartialLog) (bson.D, error) {
	if pLog.Object == nil {
		if err := pLog.MaterializeObject(); err != nil {
			return nil, err
		}
	}
	return pLog.Object, nil
}
