package oplog

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

var errV2NeedsPipeline = errors.New("v2 diff requires an update pipeline")

type v2Converter struct {
	overlap         bool
	exclusiveTarget bool
}

func aggExpr(key string, value interface{}) bson.D {
	return bson.D{{Key: key, Value: value}}
}

// A single stage evaluates every field against the same pre-update document.
func (c v2Converter) updatePipeline(prefix string, diff bson.D) (mongo.Pipeline, error) {
	var fields bson.D
	if prefix == "" {
		var err error
		fields, err = c.objectChanges("$$ROOT", diff)
		if err != nil {
			return nil, err
		}
		if needsLiteralKeys(fields) {
			return mongo.Pipeline{aggExpr("$replaceWith", c.mergeObject("$$ROOT", diff, fields))}, nil
		}
	} else {
		value, err := c.subdiff("$"+prefix, diff)
		if err != nil {
			return nil, err
		}
		fields = bson.D{{Key: prefix, Value: value}}
	}
	return mongo.Pipeline{aggExpr("$set", fields)}, nil
}

func needsLiteralKey(key string) bool {
	return key == "" || strings.HasPrefix(key, "$") || strings.Contains(key, ".")
}

func needsLiteralKeys(fields bson.D) bool {
	for _, field := range fields {
		if needsLiteralKey(field.Key) {
			return true
		}
	}
	return false
}

// A modifier value is data, even if it starts with '$' or looks like an expression.
func (c v2Converter) objectChanges(input string, diff bson.D) (bson.D, error) {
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
			if !ok {
				return nil, fmt.Errorf("unsupported document diff %q", section.Key)
			}
			value, err := c.fieldDiff(input, name, doc)
			if err != nil {
				return nil, err
			}
			fields = append(fields, bson.E{Key: name, Value: value})
		}
	}
	return fields, nil
}

// The suffix of a document's s<key> is one BSON key, even when it contains
// dots. Bind its value once so child expressions never reinterpret the key.
func (c v2Converter) fieldDiff(input, key string, diff bson.D) (interface{}, error) {
	if !needsLiteralKey(key) {
		if input == "$$ROOT" {
			return c.subdiff("$"+key, diff)
		}
		return c.subdiff(input+"."+key, diff)
	}
	value, err := c.subdiff("$$child", diff)
	if err != nil {
		return nil, err
	}
	child := aggExpr("$getField", bson.D{
		{Key: "field", Value: aggExpr("$literal", key)},
		{Key: "input", Value: input},
	})
	return aggExpr("$let", bson.D{
		{Key: "vars", Value: aggExpr("child", child)},
		{Key: "in", Value: value},
	}), nil
}

func (c v2Converter) subdiff(input string, diff bson.D) (interface{}, error) {
	array := GetKey(diff, "a") == true
	var update interface{}
	if array {
		var err error
		update, err = c.arrayExpression(input, diff)
		if err != nil {
			return nil, err
		}
	} else {
		fields, err := c.objectChanges(input, diff)
		if err != nil {
			return nil, err
		}
		update = c.mergeObject(input, diff, fields)
	}
	if !c.overlap {
		return update, nil
	}

	// Test each path independently so a replacement copied by an exclusive
	// full scan does not suppress valid sibling updates.
	kind := aggExpr("$type", input)
	matches := aggExpr("$eq", bson.A{kind, "object"})
	if array {
		matches = aggExpr("$isArray", input)
	}
	var mismatch interface{} = input
	if !c.exclusiveTarget {
		// Require the original container type even if the diff replaces
		// every element. Both operators accept null/missing, so pass their
		// type name for nullish inputs to make the write fail atomically.
		value := aggExpr("$ifNull", bson.A{input, kind})
		if array {
			mismatch = aggExpr("$slice", bson.A{value, 0})
		} else {
			mismatch = aggExpr("$mergeObjects", bson.A{value, bson.D{}})
		}
	}
	return aggExpr("$cond", bson.A{matches, update, mismatch}), nil
}

func (c v2Converter) mergeObject(input string, diff, fields bson.D) bson.D {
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
	// Construct an object from literal key/value pairs in diff order. This
	// avoids interpreting keys as paths or nesting one $setField per key.
	if needsLiteralKeys(fields) {
		pairs := make(bson.A, 0, len(fields))
		for _, field := range fields {
			if field.Value == "$$REMOVE" {
				continue // already removed from base
			}
			pairs = append(pairs, bson.D{
				{Key: "k", Value: aggExpr("$literal", field.Key)},
				{Key: "v", Value: field.Value},
			})
		}
		var entries interface{} = pairs
		if c.exclusiveTarget {
			// A guarded field may already be absent. Omit the pair without
			// a v field before $arrayToObject, but retain explicit nulls.
			entries = aggExpr("$filter", bson.D{
				{Key: "input", Value: pairs},
				{Key: "cond", Value: aggExpr("$ne", bson.A{aggExpr("$type", "$$this.v"), "missing"})},
			})
		}
		fields = aggExpr("$arrayToObject", bson.A{entries})
	}
	return aggExpr("$mergeObjects", bson.A{base, fields})
}

// Pipeline field paths do not address numeric array indexes. Splice untouched
// runs and replacements in oplog index order, stopping at the new length.
func (c v2Converter) arrayExpression(input string, diff bson.D) (interface{}, error) {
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
			update, err := c.subdiff("$$item", child)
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
