package oplog

import (
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"

	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

const (
	PrimaryKey = "_id"
)

type GenericOplog struct {
	Raw        []byte
	Parsed     *PartialLog
	SourceTime time.Time // runtime only, never serialized to wire payload
}

type ParsedLog struct {
	Timestamp primitive.Timestamp `bson:"ts" json:"ts"`
	Term      *int64              `bson:"t" json:"t"`
	// Hash maps to the oplog 'h' field.
	// omitempty is required: MongoDB 7.0+ (SERVER-69062) rejects applyOps input
	// containing 'h' with IDLUnknownField; MongoDB 9.0+ (SERVER-128506) reuses
	// 'h' as docHash with a different semantic, so the field must be absent
	// rather than serialized as null when not present in the source oplog.
	Hash          *int64            `bson:"h,omitempty" json:"h,omitempty"`
	Version       int               `bson:"v" json:"v"`
	Operation     string            `bson:"op" json:"op"`
	Gid           string            `bson:"g,omitempty" json:"g,omitempty"`
	Namespace     string            `bson:"ns" json:"ns"`
	Object        bson.D            `bson:"o" json:"o"`
	Query         bson.D            `bson:"o2" json:"o2"`                                       // update condition
	UniqueIndexes bson.M            `bson:"uk,omitempty" json:"uk,omitempty"`                   //
	LSID          bson.Raw          `bson:"lsid,omitempty" json:"lsid,omitempty"`               // mark the session id, used in transaction
	FromMigrate   bool              `bson:"fromMigrate,omitempty" json:"fromMigrate,omitempty"` // move chunk
	TxnNumber     *int64            `bson:"txnNumber,omitempty" json:"txnNumber,omitempty"`     // transaction number in session
	DocumentKey   bson.D            `bson:"documentKey,omitempty" json:"documentKey,omitempty"` // exists when source collection is sharded, only including shard key and _id
	PrevOpTime    bson.Raw          `bson:"prevOpTime,omitempty" json:"prevOpTime,omitempty"`
	UI            *primitive.Binary `bson:"ui,omitempty" json:"ui,omitempty"`                   // do not enable currently
	Upsert        bool              `bson:"b,omitempty" json:"b,omitempty"`                     // upsert for update op
	MultiOpType   *int              `bson:"multiOpType,omitempty" json:"multiOpType,omitempty"` // added in 8.0 for vectored insert
	// IsTimeseries is emitted only by MongoDB 9.0+ (DDS 10.0+) for viewless
	// time-series oplog entries (featureFlagMarkTimeseriesEventsInOplog, FCV 9.0);
	// absent on pre-9.0 oplogs and on transaction-inner operations.
	IsTimeseries bool `bson:"isTimeseries,omitempty" json:"isTimeseries,omitempty"`
	// RequiresViewlessTarget is an internal, non-wire flag propagated from a
	// flagged outer applyOps to unpacked inner operations. It enforces target
	// capability without forcing mixed ordinary inner ops onto the timeseries path.
	RequiresViewlessTarget bool `bson:"-" json:"-"`

	// Borrowed, immutable CRUD payloads. Use ObjectValue/QueryValue to read;
	// call MaterializeObject before mutating Object. Not reflected wire fields.
	objectRaw bson.Raw
	queryRaw  bson.Raw
}

type PartialLog struct {
	ParsedLog

	/*
	 * Every field subsequent declared is NEVER persistent or
	 * transfer on network connection. They only be parsed from
	 * respective logic
	 */
	UniqueIndexesUpdates bson.M // generate by CollisionMatrix
	RawSize              int    // generate by Decorator
	SourceId             int    // generate by Validator
	FieldFiltered        bool   // set by FieldFilter when it rewrites Object; the cached Raw must be re-encoded
}

func LogEntryEncode(logs []*GenericOplog) [][]byte {
	encodedLogs := make([][]byte, 0, len(logs))
	// log entry encode
	for _, log := range logs {
		if log.Raw == nil {
			if out, err := bson.Marshal(log.Parsed); err != nil {
				l.Logger.Panicf("LogEntryEncode marshal Oplog[%v] failed[%v]", log.Parsed, err)
			} else {
				encodedLogs = append(encodedLogs, out)
			}
		} else {
			encodedLogs = append(encodedLogs, log.Raw)
		}
	}
	return encodedLogs
}

func LogParsed(logs []*GenericOplog) []*PartialLog {
	parsedLogs := make([]*PartialLog, len(logs), len(logs))
	for i, log := range logs {
		parsedLogs[i] = log.Parsed
	}
	return parsedLogs
}

func NewPartialLog(data bson.M) *PartialLog {
	parsedLog := new(ParsedLog)
	logType := reflect.TypeOf(*parsedLog)
	elem := reflect.ValueOf(parsedLog).Elem()
	for i := 0; i < logType.NumField(); i++ {
		tagNameWithOption := logType.Field(i).Tag.Get("bson")
		tagName := strings.Split(tagNameWithOption, ",")[0]
		v, ok := data[tagName]
		if !ok || v == nil || tagName == "-" {
			continue
		}
		assignParsedLogField(elem.Field(i), v)
	}
	return &PartialLog{
		ParsedLog: *parsedLog,
	}
}

// assignParsedLogField assigns a decoded BSON value (typically from ConvertBsonD2MExcept)
// into a ParsedLog field without panicking on representation differences:
// bson.M vs bson.D, value vs pointer, numeric width.
func assignParsedLogField(field reflect.Value, v interface{}) {
	if !field.CanSet() {
		return
	}
	ft := field.Type()
	val := reflect.ValueOf(v)
	if val.IsValid() && val.Type().AssignableTo(ft) {
		field.Set(val)
		return
	}

	switch ft {
	case reflect.TypeOf(bson.D{}):
		switch x := v.(type) {
		case bson.D:
			field.Set(reflect.ValueOf(x))
		case bson.M:
			field.Set(reflect.ValueOf(bsonMToD(x)))
		}
		return
	case reflect.TypeOf(bson.M{}):
		switch x := v.(type) {
		case bson.M:
			field.Set(reflect.ValueOf(x))
		case bson.D:
			m, _ := ConvertBsonD2M(x)
			field.Set(reflect.ValueOf(m))
		}
		return
	case reflect.TypeOf(bson.Raw{}):
		switch x := v.(type) {
		case bson.Raw:
			field.Set(reflect.ValueOf(x))
		case bson.D:
			if raw, err := bson.Marshal(x); err == nil {
				field.Set(reflect.ValueOf(bson.Raw(raw)))
			}
		case bson.M:
			if raw, err := bson.Marshal(bsonMToD(x)); err == nil {
				field.Set(reflect.ValueOf(bson.Raw(raw)))
			}
		}
		return
	}

	if ft.Kind() == reflect.Ptr {
		elemType := ft.Elem()
		if val.IsValid() && val.Type().AssignableTo(elemType) {
			p := reflect.New(elemType)
			p.Elem().Set(val)
			field.Set(p)
			return
		}
		if val.IsValid() {
			if cv, ok := convertNumericValue(val, elemType); ok {
				p := reflect.New(elemType)
				p.Elem().Set(cv)
				field.Set(p)
			}
		}
		return
	}

	if cv, ok := convertNumericValue(val, ft); ok {
		field.Set(cv)
	}
}

func convertNumericValue(val reflect.Value, target reflect.Type) (reflect.Value, bool) {
	switch val.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		switch target.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			out := reflect.New(target).Elem()
			out.SetInt(val.Int())
			return out, true
		}
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		switch target.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			out := reflect.New(target).Elem()
			out.SetInt(int64(val.Uint()))
			return out, true
		}
	case reflect.Float32, reflect.Float64:
		switch target.Kind() {
		case reflect.Float32, reflect.Float64:
			out := reflect.New(target).Elem()
			out.SetFloat(val.Float())
			return out, true
		}
	}
	return reflect.Value{}, false
}

func bsonMToD(m bson.M) bson.D {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make(bson.D, 0, len(keys))
	for _, k := range keys {
		out = append(out, primitive.E{Key: k, Value: normalizeBsonValue(m[k])})
	}
	return out
}

func normalizeBsonValue(v interface{}) interface{} {
	switch x := v.(type) {
	case bson.M:
		return bsonMToD(x)
	case map[string]interface{}:
		return bsonMToD(bson.M(x))
	case bson.A:
		out := make(bson.A, len(x))
		for i := range x {
			out[i] = normalizeBsonValue(x[i])
		}
		return out
	case []interface{}:
		out := make(bson.A, len(x))
		for i := range x {
			out[i] = normalizeBsonValue(x[i])
		}
		return out
	default:
		return v
	}
}

func (partialLog *PartialLog) String() string {
	if ret, err := json.Marshal(partialLog.ParsedLog); err != nil {
		return err.Error()
	} else {
		return string(ret)
	}
}

// Dump will dump oplog according to the given keys, "all" == true means ignore keys
func (partialLog *PartialLog) Dump(keys map[string]struct{}, all bool) bson.D {
	var out bson.D
	logType := reflect.TypeOf(partialLog.ParsedLog)
	val := reflect.ValueOf(partialLog.ParsedLog)
	for i := 0; i < logType.NumField(); i++ {
		tagNameWithOption, ok := logType.Field(i).Tag.Lookup("bson")
		if !ok {
			continue
		}
		tagName := strings.Split(tagNameWithOption, ",")[0]
		if tagName == "-" {
			continue
		}
		if !all {
			if _, ok := keys[tagName]; !ok {
				continue
			}
		}
		if strings.Contains(","+tagNameWithOption, ",omitempty") && val.Field(i).IsZero() {
			continue
		}
		value := val.Field(i).Interface()
		if tagName == "o" {
			value = partialLog.ObjectValue()
		} else if tagName == "o2" {
			value = partialLog.QueryValue()
		}
		out = append(out, primitive.E{Key: tagName, Value: value})
	}

	return out
}

func GetKey(log bson.D, wanted string) interface{} {
	ret, _ := GetKeyWithIndex(log, wanted)
	return ret
}

func GetKeyWithIndex(log bson.D, wanted string) (interface{}, int) {
	if wanted == "" {
		wanted = PrimaryKey
	}

	// "_id" is always the first field
	for id, ele := range log {
		if ele.Key == wanted {
			return ele.Value, id
		}
	}

	return nil, 0
}

func ConvertBsonD2MExcept(input bson.D, except map[string]struct{}) (bson.M, map[string]struct{}) {
	m := bson.M{}
	keys := make(map[string]struct{}, len(input))
	for _, ele := range input {
		switch ele.Value.(type) {
		case bson.D:
			if _, ok := except[ele.Key]; ok {
				m[ele.Key] = ele.Value
			} else {
				son, _ := ConvertBsonD2M(ele.Value.(bson.D))
				m[ele.Key] = son
			}
		default:
			m[ele.Key] = ele.Value
		}

		keys[ele.Key] = struct{}{}
	}

	return m, keys
}

// ConvertBsonD2M convert bson.D to bson.M
func ConvertBsonD2M(input bson.D) (bson.M, map[string]struct{}) {
	m := bson.M{}
	keys := make(map[string]struct{}, len(input))
	for _, ele := range input {
		m[ele.Key] = ele.Value
		switch ele.Value.(type) {
		case bson.D:
			son, _ := ConvertBsonD2M(ele.Value.(bson.D))
			m[ele.Key] = son
		default:
			m[ele.Key] = ele.Value
		}
		keys[ele.Key] = struct{}{}
	}

	return m, keys
}

func ConvertBsonM2D(input bson.M) bson.D {
	output := make(bson.D, 0, len(input))
	for key, val := range input {
		output = append(output, primitive.E{
			Key:   key,
			Value: val,
		})
	}
	return output
}

// ConvertBsonM2E convert a bson.M with only 1 elem to bson.E, which can be added to other bson.D
func ConvertBsonM2E(input bson.M) (bson.E, error) {
	if len(input) > 1 {
		return bson.E{}, fmt.Errorf("input bson.M has multi elems, can't convert to bson.E")
	}
	var e bson.E
	for key, val := range input {
		e = bson.E{Key: key, Value: val}
		break
	}
	return e, nil
}

// RemoveFiled remove specified field in bson.D and return the one after modify
func RemoveFiled(input bson.D, key string) bson.D {
	flag := -1
	for id := range input {
		if input[id].Key == key {
			flag = id
			break
		}
	}

	if flag != -1 {
		input = append(input[:flag], input[flag+1:]...)
	}
	return input
}

func FindFiledPrefix(input bson.D, prefix string) bool {
	for id := range input {
		if strings.HasPrefix(input[id].Key, prefix) {
			return true
		}
	}

	return false
}

func SetFiled(input bson.D, key string, value interface{}) {
	for i, ele := range input {
		if ele.Key == key {
			input[i].Value = value
		}
	}
}

func GatherApplyOps(input []*PartialLog) (*GenericOplog, error) {
	if len(input) == 0 {
		return nil, fmt.Errorf("input list is empty")
	}

	newOplog := &PartialLog{
		ParsedLog: ParsedLog{
			Timestamp:     input[0].Timestamp,
			Operation:     "c",
			Gid:           input[0].Gid,
			Namespace:     "admin.$cmd",
			UniqueIndexes: input[0].UniqueIndexes,
			LSID:          input[0].LSID,
			FromMigrate:   input[0].FromMigrate,
		},
	}

	applyOpsList := make([]bson.M, 0, len(input))
	for _, ele := range input {
		item := bson.M{
			"op": ele.Operation,
			"ns": ele.Namespace,
			"o":  ele.ObjectValue(),
			"o2": ele.QueryValue(),
		}
		if ele.Upsert {
			item["b"] = true
		}
		if ele.IsTimeseries {
			item["isTimeseries"] = true
		}
		applyOpsList = append(applyOpsList, item)
	}
	newOplog.Object = bson.D{
		primitive.E{
			Key:   "applyOps",
			Value: applyOpsList,
		},
	}

	if out, err := bson.Marshal(newOplog); err != nil {
		return nil, fmt.Errorf("marshal new oplog[%v] failed[%v]", newOplog, err)
	} else {
		return &GenericOplog{
			Raw:    out,
			Parsed: newOplog,
		}, nil
	}
}

// DiffUpdateOplogToNormal convert diff update oplog(v2) to normal one(v1)
/*
Oplog from mongod(5.0) in sharding&replica》
Example 1:
{
    "ts": {"T": 1653449035,"I": 3},
    "v": 2,
    "op": "u",
    "ns": "test.bar",
    "o": [
        {
            "Key": "diff",
            "Value": [
                {
                    "Key": "d",
                    "Value": [
                        {
                            "Key": "ok",
                            "Value": false
                        }
                    ]
                },
                {
                    "Key": "i",
                    "Value": [
                        {
                            "Key": "plus_field",
                            "Value": 2
                        }
                    ]
                }
            ]
        }
    ],
    "o2": [
        {
            "Key": "_id",
            "Value": "628da11482387c117d4e9e45"
        }
    ]
}
// example 2:
{
    "o": {
        "$v": 2,
        "diff": {
            "d": {
                "count": false
            },
            "u": {
                "name": "orange"
            },
            "i": {
                "c": 11
            }
        }
    }
}
*/
func DiffUpdateOplogToNormal(updateObj bson.D) (interface{}, error) {
	return v2Converter{}.convertUpdate(updateObj)
}

func (c v2Converter) convertUpdate(updateObj bson.D) (interface{}, error) {
	diffObj := GetKey(updateObj, "diff")
	if diffObj == nil {
		return updateObj, fmt.Errorf("don't have diff field updateObj:[%v]", updateObj)
	}

	bsonDiffObj, ok := diffObj.(bson.D)
	if !ok {
		return updateObj, fmt.Errorf("diff field is not bson.D updateObj:[%v]", updateObj)
	}

	result, err := c.convertDiff("", bsonDiffObj)
	if err != nil {
		return updateObj, fmt.Errorf("parse diffOplog failed updateObj:[%v] err[%v]", updateObj, err)
	}

	return result, nil

}

func ConvertV2Oplog(prefixField string, obj bson.D) (interface{}, error) {
	return v2Converter{}.convertDiff(prefixField, obj)
}

func (c v2Converter) convertDiff(prefixField string, obj bson.D) (interface{}, error) {
	result, err := c.modifiers(prefixField, obj)
	if err == errV2NeedsPipeline {
		// Rebuild from the root so switching to a pipeline in one
		// subdiff cannot discard changes to its siblings.
		return c.updatePipeline(prefixField, obj)
	}
	return result, err
}

// modifiers converts a $v:2 diff into the update operators a modifier-only
// target accepts. A plain diff can carry several sections that map to the same
// operator (i and u both become $set, for example), and the generated command
// has to keep exactly one entry per operator: a document with a repeated
// "$set" key is not valid BSON and the target rejects the whole command.
// Sections are therefore folded into one operator document, in first-seen order.
func (c v2Converter) modifiers(prefixField string, obj bson.D) (bson.D, error) {
	var order []string
	sections := make(map[string]bson.D)

	for _, ele := range obj {
		if ele.Key == "d" || ele.Key == "i" || ele.Key == "u" {
			// Check BSON keys before building paths. A literal "x.y" and
			// the key "y" under "x" would otherwise both become "x.y".
			if fields, ok := ele.Value.(bson.D); ok && needsLiteralKeys(fields) {
				return nil, errV2NeedsPipeline
			}
			op := "$set"
			if ele.Key == "d" {
				op = "$unset"
			}
			values, ok := combinePrefixField(prefixField, ele.Value).(bson.D)
			if !ok {
				return obj, fmt.Errorf("expected document for diff %q, got %T", ele.Key, ele.Value)
			}
			if _, seen := sections[op]; !seen {
				order = append(order, op)
			}
			sections[op] = append(sections[op], values...)

		} else if name, ok := strings.CutPrefix(ele.Key, "s"); ok {
			// During overlap a dotted modifier could create a numeric key
			// on an object, or lose sibling changes to an ignored path error.
			if c.overlap || needsLiteralKey(name) {
				return nil, errV2NeedsPipeline
			}
			if prefixField != "" {
				name = prefixField + "." + name
			}

			child, ok := ele.Value.(bson.D)
			if !ok {
				return nil, fmt.Errorf("expected document for subdiff %q, got %T", ele.Key, ele.Value)
			}
			changes, err := c.modifiers(name, child)
			if err != nil {
				return nil, err
			}
			for _, change := range changes {
				if _, seen := sections[change.Key]; !seen {
					order = append(order, change.Key)
				}
				values, ok := change.Value.(bson.D)
				if !ok {
					return obj, fmt.Errorf("expected document for operator %q, got %T", change.Key, change.Value)
				}
				sections[change.Key] = append(sections[change.Key], values...)
			}

		} else if len(ele.Key) > 1 && ele.Key[0] == 'u' {
			values := bson.D{{
				Key:   prefixField + "." + ele.Key[1:],
				Value: ele.Value,
			}}
			if _, seen := sections["$set"]; !seen {
				order = append(order, "$set")
			}
			sections["$set"] = append(sections["$set"], values...)

		} else if ele.Key == "l" {
			return nil, errV2NeedsPipeline

		} else if ele.Key == "a" && ele.Value == true {
			continue
		} else {
			return obj, fmt.Errorf("unknow Key[%v] updateObj:[%v]", ele, obj)
		}
	}

	result := bson.D{}
	for _, op := range order {
		result = append(result, primitive.E{Key: op, Value: sections[op]})
	}
	return result, nil
}

func combinePrefixField(prefixField string, obj interface{}) interface{} {
	if len(prefixField) == 0 {
		return obj
	}

	tmpObj, ok := obj.(bson.D)
	if !ok {
		return obj
	}

	var result bson.D
	for _, ele := range tmpObj {
		result = append(result, primitive.E{
			Key:   prefixField + "." + ele.Key,
			Value: ele.Value})
	}

	return result
}

// IsLegacyIndexNamespace recognizes the legacy index collection, not similarly named user collections.
func IsLegacyIndexNamespace(ns string) bool {
	_, collection, found := strings.Cut(ns, ".")
	return found && collection == "system.indexes"
}
