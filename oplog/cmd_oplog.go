package oplog

import (
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
)

type CommandOperation struct {
	concernSyncData bool
	runOnAdmin      bool // some commands like `renameCollection` need run on admin database
	needFilter      bool // should be ignored in shake
}

var opsMap = map[string]*CommandOperation{
	"create":                   {concernSyncData: false, runOnAdmin: false, needFilter: false},
	"createIndexes":            {concernSyncData: false, runOnAdmin: false, needFilter: false},
	"collMod":                  {concernSyncData: false, runOnAdmin: false, needFilter: false},
	"dropDatabase":             {concernSyncData: false, runOnAdmin: false, needFilter: false},
	"drop":                     {concernSyncData: false, runOnAdmin: false, needFilter: false},
	"deleteIndex":              {concernSyncData: false, runOnAdmin: false, needFilter: false},
	"deleteIndexes":            {concernSyncData: false, runOnAdmin: false, needFilter: false},
	"dropIndex":                {concernSyncData: false, runOnAdmin: false, needFilter: false},
	"dropIndexes":              {concernSyncData: false, runOnAdmin: false, needFilter: false},
	"renameCollection":         {concernSyncData: false, runOnAdmin: true, needFilter: false},
	"convertToCapped":          {concernSyncData: false, runOnAdmin: false, needFilter: false},
	"emptycapped":              {concernSyncData: false, runOnAdmin: false, needFilter: false},
	"applyOps":                 {concernSyncData: true, runOnAdmin: false, needFilter: false},
	"startIndexBuild":          {concernSyncData: false, runOnAdmin: false, needFilter: true},
	"commitIndexBuild":         {concernSyncData: false, runOnAdmin: false, needFilter: false},
	"abortIndexBuild":          {concernSyncData: false, runOnAdmin: false, needFilter: true},
	"shardCollection":          {concernSyncData: false, runOnAdmin: true, needFilter: false}, // belows are for change events
	"reshardCollection":        {concernSyncData: true, runOnAdmin: true, needFilter: false},
	"refineCollectionShardKey": {concernSyncData: false, runOnAdmin: true, needFilter: false},
}

func ExtraCommandName(object interface{}) (string, bool) {
	// Command name must be at the first position; inspect raw BSON without decoding.
	var name string
	switch o := object.(type) {
	case bson.D:
		if len(o) > 0 {
			name = o[0].Key
		}
	case bson.Raw:
		if element, err := o.IndexErr(0); err == nil {
			name = element.Key()
		}
	}
	if _, exists := opsMap[name]; exists {
		return name, true
	}
	return "", false
}

func IsSyncDataCommand(operation string) bool {
	if op, ok := opsMap[strings.TrimSpace(operation)]; ok {
		return op.concernSyncData
	}
	return false
}

func IsRunOnAdminCommand(operation string) bool {
	if op, ok := opsMap[strings.TrimSpace(operation)]; ok {
		return op.runOnAdmin
	}
	return false
}

func IsNeedFilterCommand(operation string) bool {
	if op, ok := opsMap[strings.TrimSpace(operation)]; ok {
		return op.needFilter
	}
	return false
}
