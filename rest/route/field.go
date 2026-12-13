package route

import (
	"fmt"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// pathMessages are the message types whose ProtoJSON form is a single
// string or number, so one path segment can fill them.
var pathMessages = map[protoreflect.FullName]bool{
	"google.protobuf.Timestamp": true, "google.protobuf.Duration": true, "google.protobuf.FieldMask": true,
	"google.protobuf.StringValue": true, "google.protobuf.BytesValue": true, "google.protobuf.BoolValue": true,
	"google.protobuf.Int32Value": true, "google.protobuf.UInt32Value": true,
	"google.protobuf.Int64Value": true, "google.protobuf.UInt64Value": true,
	"google.protobuf.FloatValue": true, "google.protobuf.DoubleValue": true,
}

// CheckPathField reports whether a path variable can fill the request field
// at the end of fields, the path that a variable such as {book.id} names:
// a singular field of a scalar or enum type, or of a well-known type whose
// JSON form is one value, such as google.protobuf.Timestamp. google.api.http
// rules out repeated and map fields. trans/rest checks bindings with it when
// they are registered, and protoc-gen-go-trans when it generates them.
func CheckPathField(fields []protoreflect.FieldDescriptor) error {
	if len(fields) == 0 {
		return fmt.Errorf("unknown field")
	}
	f := fields[len(fields)-1]
	switch {
	case f.IsList() || f.IsMap():
		return fmt.Errorf("%s must not be repeated or a map", f.FullName())
	case f.Message() != nil && !pathMessages[f.Message().FullName()]:
		return fmt.Errorf("%s must be a scalar, an enum or a well-known value type, not %s", f.FullName(), f.Message().FullName())
	}
	return nil
}
