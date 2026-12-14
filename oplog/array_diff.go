package oplog

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

var errArrayTruncation = errors.New("array truncation requires an update pipeline")

func aggExpr(key string, value interface{}) bson.D {
	return bson.D{{Key: key, Value: value}}
}

// A single $set stage evaluates every field against the same pre-update document.
func v2UpdatePipeline(prefix string, diff bson.D) (mongo.Pipeline, error) {
	var fields bson.D
	if prefix == "" {
		var err error
		fields, err = v2ObjectChanges("$", diff)
		if err != nil {
			return nil, err
		}
	} else {
		value, err := v2Subdiff("$"+prefix, diff)
		if err != nil {
			return nil, err
		}
		fields = bson.D{{Key: prefix, Value: value}}
	}
	return mongo.Pipeline{aggExpr("$set", fields)}, nil
}

// A modifier value is data, even if it starts with '$' or looks like an expression.
func v2ObjectChanges(prefix string, diff bson.D) (bson.D, error) {
	var fields bson.D
	for _, section := range diff {
		doc, ok := section.Value.(bson.D)
		if !ok {
			return nil, fmt.Errorf("expected document for diff %q, got %T", section.Key, section.Value)
		}
		switch section.Key {
		case "d", "i", "u":
			for _, field := range doc {
				if section.Key == "d" {
					fields = append(fields, bson.E{Key: field.Key, Value: "$$REMOVE"})
				} else {
					fields = append(fields, bson.E{Key: field.Key, Value: aggExpr("$literal", field.Value)})
				}
			}
		default:
			name, ok := strings.CutPrefix(section.Key, "s")
			if !ok || name == "" {
				return nil, fmt.Errorf("unsupported document diff %q", section.Key)
			}
			value, err := v2Subdiff(prefix+name, doc)
			if err != nil {
				return nil, err
			}
			fields = append(fields, bson.E{Key: name, Value: value})
		}
	}
	for _, field := range fields {
		if field.Key == "" || strings.HasPrefix(field.Key, "$") || strings.Contains(field.Key, ".") {
			return nil, fmt.Errorf("cannot address field %q in array update pipeline", field.Key)
		}
	}
	return fields, nil
}

func v2Subdiff(input string, diff bson.D) (interface{}, error) {
	if GetKey(diff, "a") == true {
		return v2ArrayExpression(input, diff)
	}
	fields, err := v2ObjectChanges(input+".", diff)
	if err != nil {
		return nil, err
	}
	// $$REMOVE omits the field from the patch. Remove the old key from the
	// merge base too, including when this document is an array element.
	var base interface{} = input
	if deleted, ok := GetKey(diff, "d").(bson.D); ok {
		keys := make([]string, len(deleted))
		for i, field := range deleted {
			keys[i] = field.Key
		}
		// $in inherits the collection collation, but BSON field names must
		// match byte for byte. NUL cannot occur in a key, so delimit both
		// sides to avoid treating a partial name as a match.
		deletedKeys := "\x00" + strings.Join(keys, "\x00") + "\x00"
		key := aggExpr("$concat", bson.A{"\x00", "$$this.k", "\x00"})
		offset := aggExpr("$indexOfBytes", bson.A{deletedKeys, key})
		base = aggExpr("$arrayToObject", aggExpr("$filter", bson.D{
			{Key: "input", Value: aggExpr("$objectToArray", input)},
			{Key: "cond", Value: aggExpr("$eq", bson.A{offset, -1})},
		}))
	}
	return aggExpr("$mergeObjects", bson.A{base, fields}), nil
}

// Pipeline field paths do not address numeric array indexes. Splice untouched
// runs and replacements in oplog index order, stopping at the new length.
func v2ArrayExpression(input string, diff bson.D) (interface{}, error) {
	end := math.MaxInt32
	var length interface{}
	var parts bson.A
	next := 0
	for _, change := range diff {
		switch change.Key {
		case "a":
			continue
		case "l":
			var size int64
			switch n := change.Value.(type) {
			case int:
				size = int64(n)
			case int32:
				size = int64(n)
			case int64:
				size = n
			default:
				return nil, fmt.Errorf("invalid array length type %T", change.Value)
			}
			if size < 0 || size > math.MaxInt32 || length != nil || next != 0 {
				return nil, fmt.Errorf("invalid array length %d", size)
			}
			length, end = change.Value, int(size)
			continue
		}
		if len(change.Key) < 2 || (change.Key[0] != 'u' && change.Key[0] != 's') {
			return nil, fmt.Errorf("unsupported array diff %q", change.Key)
		}
		index, err := strconv.Atoi(change.Key[1:])
		if err != nil || index < next || index >= end {
			return nil, fmt.Errorf("invalid array diff index %q", change.Key)
		}
		if index > next {
			parts = append(parts, aggExpr("$slice", bson.A{input, next, index - next}))
		}
		value := aggExpr("$literal", change.Value)
		if change.Key[0] == 's' {
			child, ok := change.Value.(bson.D)
			if !ok {
				return nil, fmt.Errorf("expected document for array subdiff %q", change.Key)
			}
			update, err := v2Subdiff("$$item", child)
			if err != nil {
				return nil, err
			}
			value = aggExpr("$let", bson.D{
				{Key: "vars", Value: aggExpr("item", aggExpr("$arrayElemAt", bson.A{input, index}))},
				{Key: "in", Value: update},
			})
		}
		parts = append(parts, bson.A{value})
		next = index + 1
	}
	if next == 0 {
		if length == nil {
			return input, nil
		}
		return aggExpr("$slice", []interface{}{input, length}), nil
	}
	if next < end {
		parts = append(parts, aggExpr("$slice", bson.A{input, next, end - next}))
	}
	return aggExpr("$concatArrays", parts), nil
}
