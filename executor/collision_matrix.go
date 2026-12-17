package executor

import (
	"bytes"
	"fmt"
	"reflect"
	"strings"

	nimo "github.com/gugemichael/nimo4go"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/alibaba/MongoShake/v2/oplog"
	l "github.com/alibaba/MongoShake/v2/pkg/log"
)

const MultiColumnIndexSplitter = "|"

type OplogRecord struct {
	original *PartialLogWithCallback

	// wait() procedure will stop to wait for the dependent OplogRecord
	// that operate the equivalent index values ahead of the this one
	// we would insert sync mutex here !
	wait func()
}

type CollisionMatrix interface {
	// split oplogs into safety segments
	split(logs []*PartialLogWithCallback) [][]*PartialLogWithCallback

	convert(segment []*PartialLogWithCallback) []*OplogRecord
}

type NoopMatrix struct{}

func (noop *NoopMatrix) split(logs []*PartialLogWithCallback) [][]*PartialLogWithCallback {
	return [][]*PartialLogWithCallback{logs}
}

func (noop *NoopMatrix) convert(segment []*PartialLogWithCallback) []*OplogRecord {
	records := make([]*OplogRecord, len(segment), len(segment))
	for index, log := range segment {
		// nothing to change !
		records[index] = &OplogRecord{original: log, wait: nil}
	}
	return records
}

type OplogUniqueIdentifier struct {
	signatureTable []string

	// sequence id. order by oplogs timing
	order int

	// key is unique index column name. value is index values
	operations map[string]interface{}
}

func (oplogUniqueIdentifier *OplogUniqueIdentifier) addSignature(signature string) {
	// for every field. sum name and value signature value
	oplogUniqueIdentifier.signatureTable = append(oplogUniqueIdentifier.signatureTable, signature)
}

func fillupOperationValues(log *PartialLogWithCallback) {
	if log.partialLog.Operation != "i" && log.partialLog.Operation != "u" {
		return
	}

	// for update. need to initialize the UniqueIndexesUpdates
	if log.partialLog.Operation == "u" {
		log.partialLog.UniqueIndexesUpdates = bson.M{}
	}

	for k := range log.partialLog.UniqueIndexes {
		// multi key index like "name|phone", separated by MultiColumnIndexSplitter
		// every index value should be fetched respectively from oplog.o
		for _, singleIndex := range strings.Split(k, MultiColumnIndexSplitter) {
			// single index may be "aaa" or "aaa.bbb.ccc"
			value := log.partialLog.IndexValue(singleIndex)

			var fill interface{}
			switch log.partialLog.Operation {
			case "i":
				fill = log.partialLog.UniqueIndexes[k]
			case "u":
				fill = log.partialLog.UniqueIndexesUpdates[k]
			}

			if fill == nil {
				fill = make([]interface{}, 0)
			}

			if array, ok := fill.([]interface{}); ok {
				// doesn't find the target value. just fill NULL into it
				array = append(array, value)

				// reset to uk
				switch log.partialLog.Operation {
				case "i":
					log.partialLog.UniqueIndexes[k] = array
				case "u":
					log.partialLog.UniqueIndexesUpdates[k] = array
				}
			}
		}
	}
}

func newUniqueIdentifier(order int, log *PartialLogWithCallback) *OplogUniqueIdentifier {
	nimo.AssertTrue(len(log.partialLog.UniqueIndexes) != 0, "make identifier of empty indexes wrong")

	// first of all, we need to fill up the oplog.uk column field
	// if the operation is equal to "i","u"
	fillupOperationValues(log)

	// construct identifier
	identifier := &OplogUniqueIdentifier{}
	identifier.order = order
	for columnName, columnValue := range log.partialLog.UniqueIndexes {
		// if column value is an array of sub values. the size of array should be exactly equals
		// for MongoDB same index. so we don't counting the size of array into "signature"
		identifier.addSignature(fmt.Sprintf("%f", calculateSignature(columnName)+calculateSignature(columnValue)))
	}

	// for update only
	if log.partialLog.Operation == "u" {
		for columnName, columnValue := range log.partialLog.UniqueIndexesUpdates {
			identifier.addSignature(fmt.Sprintf("%f", calculateSignature(columnName)+calculateSignature(columnValue)))
		}
	}

	identifier.operations = log.partialLog.UniqueIndexes
	return identifier
}

func calculateSignature(object interface{}) (sign float64) {
	if object == nil {
		// prime number. different from boolean
		return 3
	}

	switch o := object.(type) {
	case bson.M: // recursive
		for k, v := range o {
			sign += calculateSignature(k)
			sign += calculateSignature(v)
		}
	case []interface{}: // recursive
		for _, v := range o {
			sign += calculateSignature(v)
		}
	case bson.Binary: // byte array
		for _, c := range o.Data {
			// consult from Java String.hashcode()
			sign = 31.0*sign + float64(c)
		}
	case string:
		for _, c := range o {
			// consult from Java String.hashcode()
			sign = 31.0*sign + float64(c)
		}
	case []byte:
		for _, c := range o {
			// consult from Java String.hashcode()
			sign = 31.0*sign + float64(c)
		}
	case bson.Timestamp: // numbers
		// o.T is a uint32, so o.T<<32 is always zero; the shift has to happen
		// after widening. Above 2^53 the float64 conversion rounds the
		// increment away, which is why the test only asserts exactness for
		// small T -- see TestCalculateSignatureUsesTimestampSeconds.
		sign = float64(int64(o.T)<<32 + int64(o.I))
	case int, uint, int8, uint8, int16, uint16, int32, uint32, int64, uint64, float32, float64:
		if v, ok := object.(float64); ok {
			sign = float64(v)
		}

	case bool: // boolean
		sign++
		if o {
			sign++
		}
	default:
		nimo.Assert(fmt.Sprintf("bson value signature type is not recognized [%d, %s]", reflect.TypeOf(object).Kind(),
			reflect.TypeOf(object).Name()))
		l.Logger.Criticalf("Bson value signature type is not recognized [%d, %s]", reflect.TypeOf(object).Kind(),
			reflect.TypeOf(object).Name())

		// default value represents may be conflict. the signature is unsafe. just speed up !
		// so simply sum zero value here
		return 0
	}

	return sign
}

func ExactlyMatch(first, second interface{}) bool {
	// both of them are null is accept. This has to come first: reflect.TypeOf(nil)
	// is a nil reflect.Type, so calling Kind() on it below would panic.
	if first == nil && second == nil {
		return true
	}
	if (first != nil && second == nil) || (first == nil && second != nil) ||
		reflect.TypeOf(first).Kind() != reflect.TypeOf(second).Kind() {
		return false
	}

	switch o := first.(type) {
	case bson.M: // recursive
		// second may arrive as either map form: the unnamed map[string]interface{}
		// or the named bson.M (utils.UnmarshalBSON restores v1's bson.M nesting, and
		// bson.M does not satisfy an assertion to the unnamed type). Accept both so
		// the per-key comparison still runs. bson.D cannot reach this branch: the
		// Kind() guard above rejects a slice against first's map Kind.
		var v map[string]interface{}
		var ok bool
		switch s := second.(type) {
		case bson.M:
			v, ok = s, true
		case map[string]interface{}:
			v, ok = s, true
		}
		for key := range o {
			if ok && !ExactlyMatch(o[key], v[key]) {
				return false
			}
		}
	case []interface{}: // recursive
		if v, ok := second.([]interface{}); ok {
			if len(o) != len(v) {
				return false
			}
		}
		for i := range o {
			if v, ok := second.([]interface{}); ok && !ExactlyMatch(o[i], v[i]) {
				return false
			}
		}
	case []byte: // byte array
		if v, ok := second.([]byte); ok {
			return bytes.Compare(o, v) == 0
		}
	case bson.Binary:
		if v, ok := second.(bson.Binary); ok {
			return bytes.Compare(o.Data, v.Data) == 0
		}
	case string:
		if v, ok := second.(string); ok {
			return o == v
		}
	case bson.Timestamp: // numbers
		return (first.(bson.Timestamp)).Equal(second.(bson.Timestamp))
	case int, uint, int8, uint8, int16, uint16, int32, uint32, int64, uint64, float32, float64:
		if v1, ok := first.(float64); ok {
			if v2, ok := second.(float64); ok {
				return v1 == v2
			}
		}
	case bool: // boolean
		if v, ok := second.(bool); ok {
			return o == v
		}
	default:
		nimo.Assert(fmt.Sprintf("bson value check similar. not recognized [%s]", reflect.TypeOf(first).Name()))
		l.Logger.Criticalf("bson value check similar. not recognized [%s]", reflect.TypeOf(first).Name())
	}

	// TODO: execute path may be walked from DEFAULT we meet something that the type
	// we don't know now. for safety, we treat these oplogs' unique indexes as equal exactly !!
	// This may cause more segments to be split but is safer.
	return true
}

func intersectionInOrder(one bson.M, other bson.M) bool {
	// Keep scanning: returning on the first shared key would miss a later column
	// whose values do match, and Go's randomised map order made that
	// non-deterministic. Detecting more conflicts is the safe direction here.
	for k1, v1 := range one {
		if v2, exist := other[k1]; exist && ExactlyMatch(v1, v2) {
			return true
		}
	}
	return false
}

func intersection(this bson.M, other bson.M) bool {
	if len(this) == 0 || len(other) == 0 {
		return false
	}

	// compare each other
	return intersectionInOrder(this, other) || intersectionInOrder(other, this)
}

func haveMutualIndex(first, second *oplog.PartialLog) bool {
	if first == second {
		return false
	}

	var firstId, secondId bson.ObjectID
	var got bool
	firstId, got = oplog.GetIdOrNSFromOplog(first).(bson.ObjectID)
	secondId, got = oplog.GetIdOrNSFromOplog(second).(bson.ObjectID)

	if got && firstId.Hex() == secondId.Hex() {
		// oplogs operate the single MongoDB record. they should be serialized by executor
		return false
	}

	// unified approach for insert, update, delete
	return intersection(first.UniqueIndexes, second.UniqueIndexes) ||
		intersection(first.UniqueIndexes, second.UniqueIndexesUpdates) ||
		intersection(first.UniqueIndexesUpdates, second.UniqueIndexes) ||
		intersection(first.UniqueIndexesUpdates, second.UniqueIndexesUpdates)
}

// BarrierMatrix only split oplogs into segments. without convert stage stage.
type BarrierMatrix struct {
	NoopMatrix

	//	original []*PartialLogWithCallback
}

func NewBarrierMatrix() *BarrierMatrix {
	return &BarrierMatrix{NoopMatrix{}}
}

func (*BarrierMatrix) split(logs []*PartialLogWithCallback) [][]*PartialLogWithCallback {
	var segmentList [][]*PartialLogWithCallback
	var seg []*PartialLogWithCallback
	var identifier *OplogUniqueIdentifier
	signatureSet := make(map[string][]*PartialLogWithCallback)
	for i, log := range logs {
		// put the log into segment straightly if no unique index operations found
		if len(log.partialLog.UniqueIndexes) != 0 {
			identifier = newUniqueIdentifier(i, log)
			for _, current := range identifier.signatureTable {
				if potentialCandidates, exist := signatureSet[current]; exist {
					// found possible conflict keys
					for _, candidate := range potentialCandidates {
						// candidate and the "log" may be the same one !
						if haveMutualIndex(candidate.partialLog, log.partialLog) {
							// add this signature to duplication list
							segmentList = append(segmentList, seg)
							seg = nil
							break
						}
					}
					l.Logger.Warnf("Logs have same identifier signature. but don't exactly match. signature : %s", current)
				}
				signatureSet[current] = append(signatureSet[current], log)
			}
		}

		seg = append(seg, log)
	}

	if len(seg) != 0 {
		segmentList = append(segmentList, seg)
	}

	l.Logger.Infof("Barrier matrix split vector to length %d", len(segmentList))
	return segmentList
}

func (barrier *BarrierMatrix) convert(segment []*PartialLogWithCallback) []*OplogRecord {
	return barrier.NoopMatrix.convert(segment)
}
