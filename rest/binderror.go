package rest

import (
	"bytes"
	"encoding/json/jsontext"
	"strconv"
	"strings"

	"github.com/luminyra/veto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// bindError is a request that does not fit its binding: a veto validation
// error, so that clients get its field violations and a translator its
// reasons and parameters. It is also an InvalidArgument status.
type bindError struct{ invalid *veto.Error }

func (e *bindError) Error() string { return e.invalid.Error() }
func (e *bindError) Unwrap() error { return e.invalid }

func (e *bindError) GRPCStatus() *status.Status {
	v := e.invalid.Violations[0]
	st := status.New(codes.InvalidArgument, e.invalid.Error())
	detailed, err := st.WithDetails(&errdetails.BadRequest{FieldViolations: []*errdetails.BadRequest_FieldViolation{
		{Field: v.Field, Description: v.Message, Reason: v.Reason},
	}})
	if err != nil {
		return st // A field name that is not valid UTF-8.
	}
	return detailed
}

func newBindError(v veto.Violation) error {
	return &bindError{&veto.Error{Violations: []veto.Violation{v}}}
}

// violation reports what is wrong with field. The reason comes first, where
// glot's test of the produced keys looks for it.
func violation(reason, field, message string) error {
	return newBindError(veto.Violation{Field: field, Reason: reason, Message: message})
}

// bodyPrefix starts the message of a violation by the body as a whole, as in
// trans.ReadJSON.
const bodyPrefix = "request body "

// typeMismatch says that field does not hold a value of the JSON type want,
// one of the names that trans.ReadJSON uses.
func typeMismatch(field, want string) veto.Violation {
	article := map[string]string{"number": "a ", "string": "a ", "boolean": "a ", "object": "an ", "array": "an "}
	v := veto.Violation{Field: field, Reason: "INVALID_TYPE", Message: "must be " + article[want] + want,
		Params: map[string]any{"type": want}}
	if field == "" {
		v.Message = bodyPrefix + v.Message
	}
	return v
}

func invalidValue(field string) veto.Violation {
	v := veto.Violation{Field: field, Reason: "INVALID_VALUE", Message: "has an invalid value"}
	if field == "" {
		v.Message = bodyPrefix + v.Message
	}
	return v
}

// renameField gives the violation of a path or query value the name that the
// client used.
func renameField(err error, name string) error {
	if e, ok := err.(*bindError); ok {
		e.invalid.Violations[0].Field = name
	}
	return err
}

// jsonType returns the JSON type that a value of field has, one element for a
// repeated field, or "" when several do.
func jsonType(field protoreflect.FieldDescriptor) string {
	switch field.Kind() {
	case protoreflect.BoolKind:
		return "boolean"
	case protoreflect.StringKind, protoreflect.BytesKind, protoreflect.EnumKind:
		return "string"
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return messageType(field.Message())
	}
	return "number"
}

func messageType(desc protoreflect.MessageDescriptor) string {
	switch desc.FullName() {
	case "google.protobuf.Value":
		return ""
	case "google.protobuf.ListValue":
		return "array"
	case "google.protobuf.BoolValue":
		return "boolean"
	case "google.protobuf.StringValue", "google.protobuf.BytesValue", "google.protobuf.Timestamp",
		"google.protobuf.Duration", "google.protobuf.FieldMask":
		return "string"
	case "google.protobuf.Int32Value", "google.protobuf.UInt32Value", "google.protobuf.Int64Value",
		"google.protobuf.UInt64Value", "google.protobuf.FloatValue", "google.protobuf.DoubleValue":
		return "number"
	}
	return "object"
}

// wrongValue describes a JSON value that was rejected for a place that takes
// the JSON type want. ProtoJSON also accepts enum numbers and numbers
// written as strings.
func wrongValue(field, want string, raw jsontext.Value, enum bool) veto.Violation {
	var matches bool
	switch kind := raw.Kind(); want {
	case "":
		matches = true
	case "number":
		matches = kind == '0'
		if kind == '"' {
			text, err := jsontext.AppendUnquote(nil, raw)
			matches = err == nil && isNumberText(string(text))
		}
	case "string":
		matches = kind == '"' || enum && kind == '0'
	case "boolean":
		matches = kind == 't' || kind == 'f'
	case "object":
		matches = kind == '{'
	case "array":
		matches = kind == '['
	}
	if matches {
		return invalidValue(field)
	}
	return typeMismatch(field, want)
}

func isNumberText(s string) bool {
	return isJSONNumber(s) || s == "NaN" || s == "Infinity" || s == "-Infinity"
}

// maxBodyDepth bounds how far locator follows nested messages.
const maxBodyDepth = 16

// locator finds the value that made protojson reject a body. It asks
// protojson itself about one value at a time rather than reading the text of
// its error, and runs only after a body failed to decode.
type locator struct{ options protojson.UnmarshalOptions }

// accepts reports whether raw decodes as the field of a message like m.
func (l locator) accepts(m protoreflect.Message, field protoreflect.FieldDescriptor, raw ...[]byte) bool {
	object, _ := jsontext.AppendQuote([]byte{'{'}, field.JSONName())
	object = append(object, ':')
	for _, part := range raw {
		object = append(object, part...)
	}
	return l.options.Unmarshal(append(object, '}'), m.New().Interface()) == nil
}

// message returns the violation of the first member of raw that m does not
// accept, or false when each one is accepted on its own, as with two members
// of a oneof.
func (l locator) message(m protoreflect.Message, raw jsontext.Value, path string, depth int) (veto.Violation, bool) {
	if raw.Kind() != '{' {
		return wrongValue(path, "object", raw, false), true
	}
	fields := m.Descriptor().Fields()
	for name, value := range members(raw) {
		field := fields.ByJSONName(name)
		if field == nil {
			field = fields.ByTextName(name)
		}
		if field == nil || l.accepts(m, field, value) {
			continue
		}
		at := name
		if path != "" {
			at = path + "." + name
		}
		return l.field(m, field, value, at, depth), true
	}
	return veto.Violation{}, false
}

// field returns the violation in raw, which m does not accept for field.
func (l locator) field(m protoreflect.Message, field protoreflect.FieldDescriptor, raw jsontext.Value, path string, depth int) veto.Violation {
	switch {
	case field.IsList():
		if raw.Kind() != '[' {
			return wrongValue(path, "array", raw, false)
		}
		i := 0
		for value := range elements(raw) {
			if !l.accepts(m, field, []byte{'['}, value, []byte{']'}) {
				return l.value(func() protoreflect.Message { return m.NewField(field).List().NewElement().Message() },
					field, value, path+"["+strconv.Itoa(i)+"]", depth)
			}
			i++
		}
	case field.IsMap():
		if raw.Kind() != '{' {
			return wrongValue(path, "object", raw, false)
		}
		for name, value := range members(raw) {
			key, _ := jsontext.AppendQuote([]byte{'{'}, name)
			if !l.accepts(m, field, key, []byte{':'}, value, []byte{'}'}) {
				return l.value(func() protoreflect.Message { return m.NewField(field).Map().NewValue().Message() },
					field.MapValue(), value, strings.TrimPrefix(path+"."+name, "."), depth)
			}
		}
	default:
		return l.value(func() protoreflect.Message { return m.NewField(field).Message() }, field, raw, path, depth)
	}
	return invalidValue(path)
}

// value returns the violation in one value of field; child returns a new
// message for it when field holds messages.
func (l locator) value(child func() protoreflect.Message, field protoreflect.FieldDescriptor, raw jsontext.Value, path string, depth int) veto.Violation {
	if desc := field.Message(); desc != nil && !isWellKnown(desc.FullName()) {
		if depth < maxBodyDepth {
			if v, ok := l.message(child(), raw, path, depth+1); ok {
				return v
			}
		}
		return invalidValue(path)
	}
	return wrongValue(path, jsonType(field), raw, field.Enum() != nil)
}

// members yields the members of a valid JSON object in order.
func members(object jsontext.Value) func(func(string, jsontext.Value) bool) {
	return func(yield func(string, jsontext.Value) bool) {
		decoder := jsontext.NewDecoder(bytes.NewReader(object), jsontext.AllowDuplicateNames(true))
		if _, err := decoder.ReadToken(); err != nil {
			return
		}
		for decoder.PeekKind() == '"' {
			token, err := decoder.ReadToken()
			if err != nil {
				return
			}
			name := token.String()
			value, err := decoder.ReadValue()
			if err != nil || !yield(name, value.Clone()) {
				return
			}
		}
	}
}

// elements yields the elements of a valid JSON array.
func elements(array jsontext.Value) func(func(jsontext.Value) bool) {
	return func(yield func(jsontext.Value) bool) {
		decoder := jsontext.NewDecoder(bytes.NewReader(array), jsontext.AllowDuplicateNames(true))
		if _, err := decoder.ReadToken(); err != nil {
			return
		}
		for decoder.PeekKind() != ']' {
			value, err := decoder.ReadValue()
			if err != nil || !yield(value.Clone()) {
				return
			}
		}
	}
}
