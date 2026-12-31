package oplog

import (
	"encoding/json"

	"go.mongodb.org/mongo-driver/v2/bson"

	utils "github.com/alibaba/MongoShake/v2/common"
)

// Driver v2's bson.D.MarshalJSON encodes an ordered document as a JSON object,
// while v1 encoded the slice as an array of {Key,Value} elements. Preserve the
// v1 wire shape for downstream consumers of the plain JSON tunnel format.
type legacyJSOND []legacyJSONE

type legacyJSONE struct {
	Key   string
	Value interface{}
}

type legacyJSONM map[string]interface{}

type legacyJSONA []interface{}

type legacyJSONParsedLog struct {
	Timestamp     bson.Timestamp `json:"ts"`
	Term          *int64         `json:"t"`
	Hash          *int64         `json:"h,omitempty"`
	Version       int            `json:"v"`
	Operation     string         `json:"op"`
	Gid           string         `json:"g,omitempty"`
	Namespace     string         `json:"ns"`
	Object        legacyJSOND    `json:"o"`
	Query         legacyJSOND    `json:"o2"`
	UniqueIndexes legacyJSONM    `json:"uk,omitempty"`
	LSID          bson.Raw       `json:"lsid,omitempty"`
	FromMigrate   bool           `json:"fromMigrate,omitempty"`
	TxnNumber     *int64         `json:"txnNumber,omitempty"`
	DocumentKey   legacyJSOND    `json:"documentKey,omitempty"`
	PrevOpTime    bson.Raw       `json:"prevOpTime,omitempty"`
	UI            *bson.Binary   `json:"ui,omitempty"`
	Upsert        bool           `json:"b,omitempty"`
	MultiOpType   *int           `json:"multiOpType,omitempty"`
	IsTimeseries  bool           `json:"isTimeseries,omitempty"`
}

func legacyJSONValue(v interface{}) interface{} {
	switch x := v.(type) {
	case bson.D:
		if x == nil {
			return legacyJSOND(nil)
		}
		out := make(legacyJSOND, len(x))
		for i, e := range x {
			out[i] = legacyJSONE{Key: e.Key, Value: legacyJSONValue(e.Value)}
		}
		return out
	case bson.M:
		if x == nil {
			return legacyJSONM(nil)
		}
		out := make(legacyJSONM, len(x))
		for k, val := range x {
			out[k] = legacyJSONValue(val)
		}
		return out
	case bson.A:
		if x == nil {
			return legacyJSONA(nil)
		}
		out := make(legacyJSONA, len(x))
		for i, val := range x {
			out[i] = legacyJSONValue(val)
		}
		return out
	case []interface{}:
		if x == nil {
			return []interface{}(nil)
		}
		out := make([]interface{}, len(x))
		for i, val := range x {
			out[i] = legacyJSONValue(val)
		}
		return out
	case map[string]interface{}:
		if x == nil {
			return map[string]interface{}(nil)
		}
		out := make(map[string]interface{}, len(x))
		for k, val := range x {
			out[k] = legacyJSONValue(val)
		}
		return out
	case bson.CodeWithScope:
		return struct {
			Code  bson.JavaScript
			Scope interface{}
		}{Code: x.Code, Scope: legacyJSONValue(x.Scope)}
	default:
		return v
	}
}

// MarshalLegacyJSON encodes a ParsedLog the way driver v1's encoding/json
// produced it for the plain JSON tunnel format.
func (p ParsedLog) MarshalLegacyJSON() ([]byte, error) {
	if err := p.MaterializeObject(); err != nil {
		return nil, err
	}
	if p.Query == nil && p.queryRaw != nil {
		if err := utils.UnmarshalBSON(p.queryRaw, &p.Query); err != nil {
			return nil, err
		}
	}
	return json.Marshal(legacyJSONParsedLog{
		Timestamp:     p.Timestamp,
		Term:          p.Term,
		Hash:          p.Hash,
		Version:       p.Version,
		Operation:     p.Operation,
		Gid:           p.Gid,
		Namespace:     p.Namespace,
		Object:        legacyJSONValue(p.Object).(legacyJSOND),
		Query:         legacyJSONValue(p.Query).(legacyJSOND),
		UniqueIndexes: legacyJSONValue(p.UniqueIndexes).(legacyJSONM),
		LSID:          p.LSID,
		FromMigrate:   p.FromMigrate,
		TxnNumber:     p.TxnNumber,
		DocumentKey:   legacyJSONValue(p.DocumentKey).(legacyJSOND),
		PrevOpTime:    p.PrevOpTime,
		UI:            p.UI,
		Upsert:        p.Upsert,
		MultiOpType:   p.MultiOpType,
		IsTimeseries:  p.IsTimeseries,
	})
}
