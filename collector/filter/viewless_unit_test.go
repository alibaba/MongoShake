package filter

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/alibaba/MongoShake/v2/oplog"
)

func TestViewlessUnitFilter(t *testing.T) {
	// viewless DML ns is already logical; whitelist should pass it
	f := NewNamespaceFilter([]string{"test.ts"}, nil)
	log := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Namespace: "test.ts",
		Operation: "u",
	}}
	assert.False(t, f.Filter(log))

	// blacklist should filter it
	fb := NewNamespaceFilter(nil, []string{"test.ts"})
	assert.True(t, fb.Filter(log))

	// viewless DDL command object uses logical collection name
	ddl := &oplog.PartialLog{ParsedLog: oplog.ParsedLog{
		Namespace: "test.$cmd",
		Operation: "c",
		Object: bson.D{
			{Key: "commitIndexBuild", Value: "ts"},
			{Key: "indexes", Value: bson.A{}},
		},
	}}
	assert.False(t, f.Filter(ddl))
	assert.True(t, fb.Filter(ddl))

	// autologous filter must not drop viewless logical ns or its DDL
	af := new(AutologousFilter)
	assert.False(t, af.Filter(log))
	assert.False(t, af.Filter(ddl))
}
