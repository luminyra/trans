package rest

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"reflect"
	"testing"

	"github.com/luminyra/trans/rest/internal/fieldpath"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/typepb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestResponseBodyField(t *testing.T) {
	// The unrelated invalid name would prevent encoding the entire response.
	file := &descriptorpb.FileDescriptorProto{Name: new("\xff"), Options: &descriptorpb.FileOptions{JavaPackage: new("pkg")}}
	for _, tc := range []struct {
		name       string
		response   proto.Message
		path, want string
	}{
		{"nested scalar", file, "options.javaPackage", `"pkg"`},
		{"selected message", &descriptorpb.FileDescriptorProto{SourceCodeInfo: &descriptorpb.SourceCodeInfo{}}, "sourceCodeInfo", `{"location":[]}`},
		{"message map", &healthpb.HealthListResponse{Statuses: map[string]*healthpb.HealthCheckResponse{"svc": {Status: healthpb.HealthCheckResponse_SERVING}}}, "statuses", `{"svc":{"status":"SERVING"}}`},
		{"nested WKT", structpb.NewStructValue(&structpb.Struct{Fields: map[string]*structpb.Value{"size": structpb.NewNumberValue(3)}}), "structValue", `{"size":3}`},
		{"list", &descriptorpb.FileDescriptorProto{Dependency: []string{"x", "y"}}, "dependency", `["x","y"]`},
		{"empty list", &descriptorpb.FileDescriptorProto{}, "dependency", `[]`},
		{"empty map", &healthpb.HealthListResponse{}, "statuses", `{}`},
		{"absent nested", &descriptorpb.FileDescriptorProto{}, "options.java_package", `null`},
		{"absent optional", &descriptorpb.FileDescriptorProto{}, "name", `null`},
		{"empty proto3 scalar", &typepb.Type{}, "name", `""`},
		{"absent oneof", structpb.NewBoolValue(true), "numberValue", `null`},
		{"selected oneof", structpb.NewBoolValue(true), "boolValue", `true`},
		{"wrapper scalar", wrapperspb.String("test"), "value", `"test"`},
		{"WKT int64", &timestamppb.Timestamp{Seconds: 9007199254740993}, "seconds", `"9007199254740993"`},
		{"WKT default int64", &durationpb.Duration{}, "seconds", `"0"`},
		{"WKT bytes", &anypb.Any{TypeUrl: "unknown", Value: []byte{0xff}}, "value", `"/w=="`},
		{"WKT list", &fieldmaskpb.FieldMask{Paths: []string{"a_b", "c"}}, "paths", `["a_b","c"]`},
		{"WKT map", &structpb.Struct{Fields: map[string]*structpb.Value{"fields": structpb.NewStringValue("s")}}, "fields", `{"fields":"s"}`},
		{"full response", &healthpb.HealthCheckResponse{}, "*", `{"status":"UNKNOWN"}`},
		{"default response", &healthpb.HealthCheckResponse{}, "", `{"status":"UNKNOWN"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := marshalPath(tc.response, tc.path)
			if err != nil {
				t.Fatal(err)
			}
			var got, want any
			if err := json.Unmarshal(data, &got); err != nil {
				t.Fatalf("invalid JSON %q: %v", data, err)
			}
			if err := json.Unmarshal([]byte(tc.want), &want); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("response_body %q = %s, want %s", tc.path, data, tc.want)
			}
		})
	}
	for _, path := range []string{"invalid", "name"} {
		if _, err := marshalPath(file, path); err == nil {
			t.Errorf("expected encoding error for %q", path)
		}
	}
}

// Direct encoding must produce the same bytes as protojson. A wrapper's JSON
// form is exactly the encoding of its value field.
func TestDirectEncodingMatchesProtoJSON(t *testing.T) {
	values := []proto.Message{
		wrapperspb.String(""), wrapperspb.String("plain"), wrapperspb.String("quote\" back\\ ctl\x01\x1f del\x7f \b\f\n\r\t é 😀 <>& "),
		wrapperspb.Bool(true), wrapperspb.Bool(false), wrapperspb.Bytes(nil), wrapperspb.Bytes([]byte{0, 0xff, 0xfe, 1}),
		wrapperspb.Int32(math.MinInt32), wrapperspb.Int32(math.MaxInt32), wrapperspb.UInt32(math.MaxUint32),
		wrapperspb.Int64(math.MinInt64), wrapperspb.Int64(math.MaxInt64), wrapperspb.UInt64(math.MaxUint64),
	}
	for _, f := range []float64{0, math.Copysign(0, -1), 1, -1.5, 1e-7, 1e-6, 123456789, 1e20, 1e21, 1.5e300, 5e-324, math.MaxFloat64, math.NaN(), math.Inf(1), math.Inf(-1)} {
		values = append(values, wrapperspb.Double(f), wrapperspb.Float(float32(f)))
	}
	for _, f := range []float32{1e-7, 3.4e38, 1.1, 16777217, 1e21} {
		values = append(values, wrapperspb.Float(f))
	}
	for _, msg := range values {
		want, err := protojson.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		got, err := marshalPath(msg, "value")
		if err != nil || string(got) != string(want) {
			t.Errorf("%T %v: direct %s (%v), protojson %s", msg, msg, got, err, want)
		}
	}
	// Enums, including unknown numbers and NullValue, and map key order.
	for _, tc := range []struct {
		msg  proto.Message
		path string
	}{
		{&descriptorpb.FileOptions{OptimizeFor: descriptorpb.FileOptions_CODE_SIZE.Enum()}, "optimizeFor"},
		{&descriptorpb.FileOptions{OptimizeFor: descriptorpb.FileOptions_OptimizeMode(99).Enum()}, "optimizeFor"},
		{structpb.NewNullValue(), "nullValue"},
		{&structpb.Struct{Fields: map[string]*structpb.Value{"b": structpb.NewNumberValue(2), "a": structpb.NewNumberValue(1), "c": structpb.NewNullValue()}}, "fields"},
		{&descriptorpb.FileDescriptorProto{PublicDependency: []int32{3, -1}, WeakDependency: []int32{}}, "publicDependency"},
	} {
		full, err := protojson.Marshal(tc.msg)
		if err != nil {
			t.Fatal(err)
		}
		want := json.RawMessage(full) // A Value's or Struct's JSON form is its selected field.
		if !selfDescribing(tc.msg.ProtoReflect().Descriptor().FullName()) {
			var object map[string]json.RawMessage
			if err := json.Unmarshal(full, &object); err != nil {
				t.Fatal(err)
			}
			want = object[tc.path]
		}
		got, err := marshalPath(tc.msg, tc.path)
		var compact bytes.Buffer
		_ = json.Compact(&compact, want)
		if err != nil || string(got) != compact.String() {
			t.Errorf("%s: direct %s (%v), protojson %s", tc.path, got, err, compact.String())
		}
	}
}

// marshalPath resolves path as registration does and encodes msg with it.
func marshalPath(msg proto.Message, path string) ([]byte, error) {
	if path == "" || path == "*" {
		return marshalResponse(msg, nil, nil)
	}
	fields := fieldpath.Lookup(msg.ProtoReflect().Descriptor(), path)
	if len(fields) == 0 {
		return nil, errors.New("unknown HTTP response body field")
	}
	return marshalResponse(msg, fields, nil)
}
