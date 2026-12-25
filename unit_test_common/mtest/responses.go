// Package mtest is a minimal mock-server test harness.
//
// The response constructors and error structs below are derived from the
// MongoDB Go driver's mtest deployment_helpers.go, Copyright MongoDB, Inc.,
// licensed under the Apache License, Version 2.0.
// http://www.apache.org/licenses/LICENSE-2.0
package mtest

import "go.mongodb.org/mongo-driver/v2/bson"

type CommandError struct {
	Code    int32
	Message string
	Name    string
	Labels  []string
}

type WriteError struct {
	Index   int
	Code    int
	Message string
}

func CreateCommandErrorResponse(ce CommandError) bson.D {
	res := bson.D{{"ok", 0}, {"code", ce.Code}, {"errmsg", ce.Message}, {"codeName", ce.Name}}
	if len(ce.Labels) > 0 {
		var labelsArr bson.A
		for _, label := range ce.Labels {
			labelsArr = append(labelsArr, label)
		}
		res = append(res, bson.E{Key: "errorLabels", Value: labelsArr})
	}
	return res
}

func CreateWriteErrorsResponse(writeErrors ...WriteError) bson.D {
	arr := make(bson.A, len(writeErrors))
	for idx, we := range writeErrors {
		arr[idx] = bson.D{{"index", we.Index}, {"code", we.Code}, {"errmsg", we.Message}}
	}
	return bson.D{{"ok", 1}, {"writeErrors", arr}}
}

type BatchIdentifier string

const (
	FirstBatch BatchIdentifier = "firstBatch"
	NextBatch  BatchIdentifier = "nextBatch"
)

func CreateCursorResponse(cursorID int64, ns string, identifier BatchIdentifier, batch ...bson.D) bson.D {
	batchArr := bson.A{}
	for _, doc := range batch {
		batchArr = append(batchArr, doc)
	}

	return bson.D{
		{Key: "ok", Value: 1},
		{Key: "cursor", Value: bson.D{
			{Key: "id", Value: cursorID},
			{Key: "ns", Value: ns},
			{Key: string(identifier), Value: batchArr},
		}},
	}
}

func CreateSuccessResponse(elems ...bson.E) bson.D {
	res := bson.D{{"ok", 1}}
	return append(res, elems...)
}
