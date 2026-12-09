package utils

import (
	"bytes"
	"fmt"
	"reflect"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// UnmarshalBSON decodes a BSON document into val, restoring the nested-document
// types that driver v1 produced.
//
// WHY this exists: driver v1 propagated a document's Go type to its nested
// subdocuments — decoding into bson.M kept nested bson.M, into bson.D kept nested
// bson.D, into map[string]interface{} kept nested maps. Several production paths
// assert on that (.(bson.M) for change-stream updateDescription, .(bson.D) for
// the v2-diff executor and DDL field order). Driver v2's package-level
// bson.Unmarshal instead decodes EVERY nested document into bson.D, breaking the
// bson.M assertions; and v2 removed bson.UnmarshalWithRegistry.
//
// A single v2 decoder switch cannot reproduce v1: DefaultDocumentM forces bson.M
// even inside bson.D destinations (regressing the v2-diff executor and DDL field
// order), while the default forces bson.D inside bson.M destinations (the original
// regression). v2 does expose Decoder.SetRegistry, so this helper registers
// per-container decoders that re-decode each concrete document destination with
// the matching v2 mode, reproducing v1's "nested type follows the container" rule.
// The sub-decoders use the driver's standard registry, so there is no recursion.
func UnmarshalBSON(data []byte, val any) error {
	dec := bson.NewDecoder(bson.NewDocumentReader(bytes.NewReader(data)))
	dec.SetRegistry(v1DecodeRegistry)
	return dec.Decode(val)
}

// UnmarshalExtJSON is the extended-JSON counterpart of UnmarshalBSON. v2's
// bson.UnmarshalExtJSON has the same nested-document regression (a map destination
// gets nested bson.D instead of v1's nested maps), so it routes through the same
// v1-restoring registry.
func UnmarshalExtJSON(data []byte, canonicalOnly bool, val any) error {
	vr, err := bson.NewExtJSONValueReader(bytes.NewReader(data), canonicalOnly)
	if err != nil {
		return err
	}
	dec := bson.NewDecoder(vr)
	dec.SetRegistry(v1DecodeRegistry)
	return dec.Decode(val)
}

// V1DecodeRegistry exposes the same v1-restoring registry for mongo clients to
// install via options.ClientOptions.SetRegistry.
//
// WHY both mechanisms are needed: UnmarshalBSON/UnmarshalExtJSON only cover
// package-level bson.Unmarshal. Driver-mediated decodes (SingleResult.Decode,
// Cursor.Decode, Cursor.All) use the CLIENT's registry, which defaults to v2's
// "every nested document is bson.D" rule; the client registry in turn has no
// effect on package-level bson.Unmarshal. Production paths that assert nested
// types on driver-decoded documents (ckpt's anchor guard, quorum's currentOp
// scan) need the registry installed on the client (#948).
func V1DecodeRegistry() *bson.Registry {
	return v1DecodeRegistry
}

// v1DecodeRegistry overrides only the concrete document containers; every other
// type keeps the driver's standard decoder. Built once, read-only afterwards.
// Its base is bson.NewRegistry(), which is exactly the driver's own default
// client registry (mongo.defaultRegistry), so installing it changes nothing
// beyond the three document-container decoders.
var v1DecodeRegistry = newV1DecodeRegistry()

func newV1DecodeRegistry() *bson.Registry {
	r := bson.NewRegistry()
	r.RegisterTypeDecoder(reflect.TypeOf(bson.M{}), bson.ValueDecoderFunc(decodeNestedM))
	r.RegisterTypeDecoder(reflect.TypeOf(bson.D{}), bson.ValueDecoderFunc(decodeNestedD))
	r.RegisterTypeDecoder(reflect.TypeOf(map[string]interface{}{}), bson.ValueDecoderFunc(decodeNestedMap))
	return r
}

// rejectUndefined restores v1's rejection of BSON undefined for document
// containers: v1's D and map decoders errored on an undefined value, while v2's
// dDecodeValue and mapCodec silently decode it to a zero value. Without this
// guard the eager oplog path would accept malformed entries whose o/o2 is
// undefined (#948). Nested undefined ELEMENTS (interface{} destinations) stay
// accepted, matching v1; the golden corpus relies on that.
func rejectUndefined(vr bson.ValueReader, val reflect.Value) error {
	if vr.Type() == bson.TypeUndefined {
		return fmt.Errorf("cannot decode %v into a %s", vr.Type(), val.Type())
	}
	return nil
}

// decodeNestedM decodes a bson.M destination with nested documents as bson.M (v1).
func decodeNestedM(_ bson.DecodeContext, vr bson.ValueReader, val reflect.Value) error {
	if err := rejectUndefined(vr, val); err != nil {
		return err
	}
	dec := bson.NewDecoder(vr)
	dec.DefaultDocumentM()
	return dec.Decode(val.Addr().Interface())
}

// decodeNestedD decodes a bson.D destination with nested documents as bson.D (v1),
// preserving field order for the v2-diff executor and DDL replay.
func decodeNestedD(_ bson.DecodeContext, vr bson.ValueReader, val reflect.Value) error {
	if err := rejectUndefined(vr, val); err != nil {
		return err
	}
	return bson.NewDecoder(vr).Decode(val.Addr().Interface())
}

// decodeNestedMap decodes a plain map destination with nested documents as plain
// maps (v1).
func decodeNestedMap(_ bson.DecodeContext, vr bson.ValueReader, val reflect.Value) error {
	if err := rejectUndefined(vr, val); err != nil {
		return err
	}
	dec := bson.NewDecoder(vr)
	dec.DefaultDocumentMap()
	return dec.Decode(val.Addr().Interface())
}
