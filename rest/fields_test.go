package rest

import (
	"math"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestQueryScalars(t *testing.T) {
	for _, tc := range []struct {
		field proto.Message
		text  string
		want  any
	}{
		{wrapperspb.Bool(false), "t", true},
		{wrapperspb.String(""), "hello", "hello"},
		{wrapperspb.Bytes(nil), "-_8", []byte{0xfb, 0xff}},
		{wrapperspb.Bytes(nil), "+/8=", []byte{0xfb, 0xff}},
		{wrapperspb.Int32(0), "-2147483648", int32(math.MinInt32)},
		{wrapperspb.Int64(0), "922337203685477580.7e1", int64(math.MaxInt64)},
		{wrapperspb.UInt32(0), "429496729500E-2", uint32(math.MaxUint32)},
		{wrapperspb.UInt64(0), "18446744073709551615", uint64(math.MaxUint64)},
		{wrapperspb.UInt64(0), "-0.0", uint64(0)},
		{wrapperspb.Float(0), "1.5", float32(1.5)},
		{wrapperspb.Double(0), "Infinity", math.Inf(1)},
	} {
		m := tc.field.ProtoReflect()
		f := m.Descriptor().Fields().ByName("value")
		if err := setHTTPField(m, []protoreflect.FieldDescriptor{f}, []string{tc.text}); err != nil {
			t.Fatalf("%s: %v", f.FullName(), err)
		}
		if got := m.Get(f).Interface(); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s(%q) = %v, want %v", f.FullName(), tc.text, got, tc.want)
		}
	}
	msg := new(descriptorpb.FileDescriptorProto).ProtoReflect()
	edition := msg.Descriptor().Fields().ByName("edition")
	for _, text := range []string{"EDITION_2023", "1000"} {
		if err := setHTTPField(msg, []protoreflect.FieldDescriptor{edition}, []string{text}); err != nil || msg.Get(edition).Enum() != descriptorpb.Edition_EDITION_2023.Number() {
			t.Errorf("enum %q = %v, %v", text, msg.Get(edition), err)
		}
	}
	for _, tc := range []struct {
		field proto.Message
		text  string
	}{
		{wrapperspb.Int32(0), "2147483648"}, {wrapperspb.Int32(0), "01"}, {wrapperspb.Int32(0), "1.2"},
		{wrapperspb.Int64(0), "1e99999999999999999999999999"}, {wrapperspb.UInt64(0), "-1"},
		{wrapperspb.Float(0), "0x10p0"}, {wrapperspb.Bytes(nil), "***"}, {wrapperspb.Bool(false), "bad"},
	} {
		m := tc.field.ProtoReflect()
		f := m.Descriptor().Fields().ByName("value")
		if err := setHTTPField(m, []protoreflect.FieldDescriptor{f}, []string{tc.text}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s accepted %q: %v", f.FullName(), tc.text, err)
		}
	}
}

func TestQueryWellKnownValues(t *testing.T) {
	for _, tc := range []struct {
		text string
		want proto.Message
	}{
		{"2024-03-01T01:00:00+01:00", timestamppb.New(time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC))},
		{"-1.250s", durationpb.New(-1250 * time.Millisecond)},
		{"user.displayName,updatedAt", &fieldmaskpb.FieldMask{Paths: []string{"user.display_name", "updated_at"}}},
		{"[text]", wrapperspb.String("[text]")}, {"AQI=", wrapperspb.Bytes([]byte{1, 2})},
		{"TRUE", wrapperspb.Bool(true)}, {"-100", wrapperspb.Int32(-100)},
		{"120", wrapperspb.UInt32(120)}, {"-9007199254740993", wrapperspb.Int64(-9007199254740993)},
		{"9007199254740993", wrapperspb.UInt64(9007199254740993)},
		{"-Infinity", wrapperspb.Float(float32(math.Inf(-1)))}, {"1.234", wrapperspb.Double(1.234)},
	} {
		t.Run(string(tc.want.ProtoReflect().Descriptor().Name()), func(t *testing.T) {
			got := tc.want.ProtoReflect().New()
			if err := parseMessage(tc.text, got); err != nil || !proto.Equal(got.Interface(), tc.want) {
				t.Fatalf("parse %q = %v, %v; want %v", tc.text, got.Interface(), err, tc.want)
			}
		})
	}
	if err := parseMessage("not-a-bool", new(wrapperspb.BoolValue).ProtoReflect()); err == nil {
		t.Fatal("accepted invalid wrapped boolean")
	}
}

func TestQueryListAndMap(t *testing.T) {
	file := new(descriptorpb.FileDescriptorProto).ProtoReflect()
	list := []protoreflect.FieldDescriptor{file.Descriptor().Fields().ByName("public_dependency")}
	if err := setHTTPField(file, list, []string{"1", "2"}); err != nil {
		t.Fatal(err)
	}
	if err := setHTTPField(file, list, []string{"3", "bad"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid list = %v", err)
	}
	if got := file.Get(list[0]).List(); got.Len() != 2 || got.Get(1).Int() != 2 {
		t.Errorf("list changed after error: %v", got)
	}
	obj := new(structpb.Struct)
	m := obj.ProtoReflect()
	fields := []protoreflect.FieldDescriptor{m.Descriptor().Fields().ByName("fields")}
	if err := setHTTPMap(m, fields, "item", []string{`{"id":3}`}); err != nil || obj.Fields["item"].GetStructValue().Fields["id"].GetNumberValue() != 3 {
		t.Fatalf("map field: %v, %v", obj, err)
	}
	if err := setHTTPMap(m, fields, "item", []string{"0"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("duplicate map key: %v", err)
	}
	if err := setHTTPMap(m, fields, "bad", []string{`{`}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid map element: %v", err)
	}
}

func TestQueryTypedMapKeys(t *testing.T) {
	for _, tc := range []struct {
		kind          descriptorpb.FieldDescriptorProto_Type
		text, invalid string
		want          protoreflect.MapKey
	}{
		{descriptorpb.FieldDescriptorProto_TYPE_BOOL, "true", "1", protoreflect.ValueOfBool(true).MapKey()},
		{descriptorpb.FieldDescriptorProto_TYPE_INT64, "-9223372036854775808", "1.0", protoreflect.ValueOfInt64(math.MinInt64).MapKey()},
		{descriptorpb.FieldDescriptorProto_TYPE_UINT32, "42", "-1", protoreflect.ValueOfUint32(42).MapKey()},
	} {
		t.Run(tc.kind.String(), func(t *testing.T) {
			spec := &descriptorpb.FileDescriptorProto{
				Name: new("query.proto"), Syntax: new("proto3"),
				MessageType: []*descriptorpb.DescriptorProto{{
					Name: new("Request"),
					Field: []*descriptorpb.FieldDescriptorProto{{
						Name: new("tags"), Number: proto.Int32(1), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum(),
						Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: new(".Request.TagsEntry"),
					}},
					NestedType: []*descriptorpb.DescriptorProto{{
						Name: new("TagsEntry"), Options: &descriptorpb.MessageOptions{MapEntry: new(true)},
						Field: []*descriptorpb.FieldDescriptorProto{
							{Name: new("key"), Number: proto.Int32(1), Type: tc.kind.Enum()},
							{Name: new("value"), Number: proto.Int32(2), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
						},
					}},
				}},
			}
			file, err := protodesc.NewFile(spec, nil)
			if err != nil {
				t.Fatal(err)
			}
			m := dynamicpb.NewMessage(file.Messages().Get(0))
			field := m.Descriptor().Fields().ByName("tags")
			fields := []protoreflect.FieldDescriptor{field}
			if err := setHTTPMap(m, fields, tc.text, []string{"value"}); err != nil {
				t.Fatal(err)
			}
			if got := m.Get(field).Map().Get(tc.want).String(); got != "value" {
				t.Errorf("map value = %q", got)
			}
			if err := setHTTPMap(m, fields, tc.invalid, []string{"bad"}); status.Code(err) != codes.InvalidArgument {
				t.Errorf("accepted invalid key %q: %v", tc.invalid, err)
			}
		})
	}
}

// integerText once used a regular expression. The scanner must accept and
// rewrite exactly the same inputs.
func TestIntegerTextMatchesRegexp(t *testing.T) {
	old := regexp.MustCompile(`^(-?)(0|[1-9][0-9]*)(?:\.([0-9]+))?(?:[eE]([+-]?[0-9]+))?$`)
	reference := func(s string) string {
		parts := old.FindStringSubmatch(s)
		if parts == nil {
			return ""
		}
		digits := strings.TrimLeft(parts[2]+parts[3], "0")
		if digits == "" {
			return "0"
		}
		var exp int64
		if parts[4] != "" {
			var err error
			if exp, err = strconv.ParseInt(parts[4], 10, 32); err != nil {
				return ""
			}
		}
		trimmed := strings.TrimRight(digits, "0")
		zeros := exp - int64(len(parts[3])) + int64(len(digits)-len(trimmed))
		if zeros < 0 || int64(len(trimmed))+zeros > 20 {
			return ""
		}
		return parts[1] + trimmed + strings.Repeat("0", int(zeros))
	}
	inputs := []string{"", "-", "0", "-0", "00", "01", "+1", "1", "-1", "12", "1.", ".5", "1.5", "1.50", "1.0", "1e3", "1E3", "1e+3",
		"1e-3", "1500e-3", "1.5e3", "1e", "1e+", "-1.25e2", "9223372036854775807", "18446744073709551615", "1e19", "1e20", "1e21",
		"0.0", "0e5", "-0.0e1", "1e2147483648", "12a", "1 ", " 1", "0x10", "1_000", "١"}
	for _, a := range []string{"", "-"} {
		for _, b := range []string{"0", "7", "10", "100"} {
			for _, c := range []string{"", ".0", ".25", ".500"} {
				for _, d := range []string{"", "e0", "e1", "e-1", "E+2", "e-3"} {
					inputs = append(inputs, a+b+c+d)
				}
			}
		}
	}
	for _, s := range inputs {
		if got, want := integerText(s, false), reference(s); got != want {
			t.Errorf("integerText(%q) = %q, regexp gave %q", s, got, want)
		}
		if got, want := isJSONNumber(s), old.MatchString(s); got != want {
			t.Errorf("isJSONNumber(%q) = %v, regexp gave %v", s, got, want)
		}
	}
}

// Every well-known type that route.CheckPathField accepts parses from one
// path segment.
func TestPathMessagesParse(t *testing.T) {
	for name, text := range map[protoreflect.FullName]string{
		"google.protobuf.Timestamp": "2026-12-14T00:00:00Z", "google.protobuf.Duration": "1.5s", "google.protobuf.FieldMask": "a.b,c",
		"google.protobuf.StringValue": "x", "google.protobuf.BytesValue": "eA==", "google.protobuf.BoolValue": "true",
		"google.protobuf.Int32Value": "-1", "google.protobuf.UInt32Value": "1", "google.protobuf.Int64Value": "-1",
		"google.protobuf.UInt64Value": "1", "google.protobuf.FloatValue": "1.5", "google.protobuf.DoubleValue": "1.5",
	} {
		mt, err := protoregistry.GlobalTypes.FindMessageByName(name)
		if err != nil {
			t.Fatal(err)
		}
		if err := parseMessage(text, mt.New()); err != nil {
			t.Errorf("%s from %q: %v", name, text, err)
		}
	}
}
