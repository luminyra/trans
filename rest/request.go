package rest

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/luminyra/coll"
	"github.com/luminyra/trans/rest/internal/fieldpath"
	"github.com/luminyra/trans/rest/route"
	"github.com/luminyra/veto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// bindRule says how a binding fills its request. compileRule resolves the
// field paths once per binding, so requests only look up query parameters.
type bindRule struct {
	body, resumeField string // as declared; body is "", "*" or a field path

	rawBody      bool   // the body is a google.api.HttpBody, read as is
	bodyKey      string // canonical body path, "*" or ""
	bodyFields   []protoreflect.FieldDescriptor
	resumeKey    string
	resumeFields []protoreflect.FieldDescriptor
	params       map[string]resolvedField // by path capture name
	types        typeResolver             // resolves Any in the body; nil for the global types
}

type resolvedField struct {
	key    string // canonical proto-name path
	fields []protoreflect.FieldDescriptor
}

var errDuplicateField = errors.New("duplicate path field")

// compileRule resolves the body, resume and path capture fields of a binding
// against its request message.
func compileRule(desc protoreflect.MessageDescriptor, body, resume string, captures []string) (bindRule, error) {
	rule := bindRule{body: body, resumeField: resume, bodyKey: body}
	if body != "" && body != "*" {
		rule.bodyFields = fieldpath.Lookup(desc, body)
		if len(rule.bodyFields) == 0 {
			return rule, fmt.Errorf("unknown HTTP body field %q", body)
		}
		rule.bodyKey = canonicalPath(rule.bodyFields)
	}
	rule.rawBody = body != "" && selectsHTTPBody(desc, rule.bodyFields)
	if resume != "" {
		rule.resumeFields = fieldpath.Lookup(desc, resume)
		if len(rule.resumeFields) == 0 {
			return rule, fmt.Errorf("unknown resume field %q", resume)
		}
		rule.resumeKey = canonicalPath(rule.resumeFields)
	}
	rule.params = make(map[string]resolvedField, len(captures))
	seen := make(map[string]bool, len(captures)+1)
	if rule.resumeKey != "" {
		seen[rule.resumeKey] = true
	}
	for _, name := range captures {
		fields := fieldpath.Lookup(desc, name)
		if len(fields) == 0 {
			return rule, fmt.Errorf("unknown HTTP path field %q", name)
		}
		if err := route.CheckPathField(fields); err != nil {
			return rule, fmt.Errorf("HTTP path field %q: %w", name, err)
		}
		key := canonicalPath(fields)
		if seen[key] {
			return rule, fmt.Errorf("%w %q", errDuplicateField, name)
		}
		seen[key] = true
		rule.params[name] = resolvedField{key: key, fields: fields}
	}
	return rule, nil
}

func canonicalPath(fields []protoreflect.FieldDescriptor) string {
	if len(fields) == 1 {
		return string(fields[0].Name())
	}
	names := coll.Map(fields, func(field protoreflect.FieldDescriptor) string { return string(field.Name()) })
	return strings.Join(names, ".")
}

// bindRequest fills msg from r with a rule from compileRule.
func bindRequest(msg proto.Message, r *http.Request, params map[string]string, rule bindRule) error {
	request := msg.ProtoReflect()
	desc := request.Descriptor()
	body, resume := rule.bodyKey, rule.resumeKey
	if body != "" && r.Body != nil {
		if err := decodeBody(msg, r, rule); err != nil {
			return err
		}
	}

	type pathValue struct {
		resolvedField
		name, text string
	}
	path := make([]pathValue, 0, len(params))
	for name, text := range params {
		f, ok := rule.params[name]
		if !ok {
			return status.Errorf(codes.Internal, "unknown HTTP path field %q", name)
		}
		path = append(path, pathValue{f, name, text})
	}

	if resume != "" {
		values := r.Header.Values("Last-Event-ID")
		if len(values) > 1 {
			return violation("DUPLICATE_PARAMETER", "Last-Event-ID", "is given more than once")
		}
		if len(values) == 1 {
			if err := setHTTPField(request, rule.resumeFields, values); err != nil {
				return renameField(err, "Last-Event-ID")
			}
		}
	}

	if body != "*" {
		entries, err := queryEntries(desc, r.URL.RawQuery, func(key string) bool {
			return slices.ContainsFunc(path, func(v pathValue) bool { return v.key == key })
		}, body, resume)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if err := checkOneof(request, e.fields); err != nil {
				return err
			}
			if e.bracket {
				err = setHTTPMap(request, e.fields, e.mapKey, e.values)
			} else {
				err = setHTTPField(request, e.fields, e.values)
			}
			if err != nil {
				return renameField(err, e.name)
			}
		}
	}

	// Apply path values last, including when a query bound their parent message.
	for _, v := range path {
		if err := checkOneof(request, v.fields); err != nil {
			return err
		}
		if err := setHTTPField(request, v.fields, []string{v.text}); err != nil {
			return renameField(err, v.name)
		}
	}
	return nil
}

type queryEntry struct {
	key, mapKey string
	name        string // as the client wrote it
	fields      []protoreflect.FieldDescriptor
	bracket     bool
	values      []string
}

// queryEntries resolves known query parameters in a deterministic order.
// Parameters for fields bound by the path or inside the request body field
// are ignored. body is the canonical body field path, or empty.
func queryEntries(desc protoreflect.MessageDescriptor, raw string, pathBound func(string) bool, body, resume string) ([]queryEntry, error) {
	query, err := url.ParseQuery(raw)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid query string")
	}
	entries := make([]queryEntry, 0, len(query))
	seen := make(map[string]bool, len(query))
	bound := make(map[string]string, len(query))
	for name, values := range query {
		fieldName, mapKey, bracket := strings.Cut(name, "[")
		fields := fieldpath.Lookup(desc, fieldName)
		if len(fields) == 0 {
			continue
		}
		field := canonicalPath(fields)
		if pathBound(field) || (body != "" && (field == body || strings.HasPrefix(field, body+"."))) {
			continue
		}
		if strings.HasPrefix(body, field+".") {
			// Query values are applied after the body and would replace it.
			return nil, violation("CONFLICTS_WITH_BODY", name, "is part of the request body")
		}
		if field == resume {
			return nil, violation("RESERVED_PARAMETER", name, "cannot be set by the query")
		}
		key := field
		if bracket {
			var ok bool
			mapKey, ok = strings.CutSuffix(mapKey, "]")
			if !ok {
				return nil, violation("INVALID_FORMAT", name, "has an invalid format")
			}
			key += "[" + mapKey + "]"
		}
		// A repeated field takes every value of one parameter. Any other field,
		// or a field spelled with both its proto and JSON names, is ambiguous.
		if seen[key] || (len(values) > 1 && (bracket || !fields[len(fields)-1].IsList())) {
			return nil, violation("DUPLICATE_PARAMETER", name, "is given more than once")
		}
		seen[key] = true
		bound[field] = name
		entries = append(entries, queryEntry{key: key, mapKey: mapKey, name: name, fields: fields, bracket: bracket, values: values})
	}
	// A message parameter would replace values bound to its own fields.
	for field, name := range bound {
		for parent := field; ; {
			i := strings.LastIndexByte(parent, '.')
			if i < 0 {
				break
			}
			parent = parent[:i]
			if other, ok := bound[parent]; ok {
				return nil, newBindError(veto.Violation{Field: name, Reason: "CONFLICTS_WITH",
					Message: "conflicts with " + other, Params: map[string]any{"other": other}})
			}
		}
	}
	slices.SortFunc(entries, func(a, b queryEntry) int { return strings.Compare(a.key, b.key) })
	return entries, nil
}

// checkOneof rejects a value for a oneof member when another member is set.
func checkOneof(msg protoreflect.Message, fields []protoreflect.FieldDescriptor) error {
	for _, field := range fields {
		if of := field.ContainingOneof(); of != nil && !of.IsSynthetic() {
			if set := msg.WhichOneof(of); set != nil && set.Number() != field.Number() {
				return violation("CONFLICTING_VALUES", string(of.Name()), "takes only one of its alternatives")
			}
		}
		if field.Message() == nil || field.IsList() || field.IsMap() || !msg.Has(field) {
			return nil
		}
		msg = msg.Get(field).Message()
	}
	return nil
}

func decodeBody(msg proto.Message, r *http.Request, rule bindRule) error {
	raw, err := readBody(r)
	if err != nil {
		return readError(err)
	}
	if rule.rawBody {
		setHTTPBody(msg.ProtoReflect(), rule.bodyFields, r.Header.Get("Content-Type"), raw)
		return nil
	}
	return decodeJSON(msg, raw, rule.bodyFields, rule.types)
}

// decodeJSON fills the request, or the body field, from one JSON value.
func decodeJSON(msg proto.Message, raw []byte, fields []protoreflect.FieldDescriptor, types typeResolver) error {
	if raw = bytes.TrimSpace(raw); len(raw) == 0 {
		return nil
	}
	if err := unmarshalBody(msg, raw, fields, types); err != nil {
		if status.Code(err) == codes.InvalidArgument {
			return bodyError(msg.ProtoReflect(), raw, fields, types)
		}
		return err
	}
	return nil
}

// readBody reads the whole body once. A declared length presizes the buffer,
// capped so that a false Content-Length cannot reserve much memory.
func readBody(r *http.Request) ([]byte, error) { return readAll(r.Body, r.ContentLength) }

// readAll reads body, whose declared length is n or -1 when unknown.
func readAll(body io.Reader, n int64) ([]byte, error) {
	var buf bytes.Buffer
	if n > 0 {
		buf.Grow(int(min(n, 1<<20)) + 1) // +1 lets ReadFrom see EOF without growing.
	}
	_, err := buf.ReadFrom(body)
	return buf.Bytes(), err
}

// bodyError explains a rejected body. It runs only after decoding failed,
// so valid requests parse their JSON once.
func bodyError(msg protoreflect.Message, raw []byte, fields []protoreflect.FieldDescriptor, types typeResolver) error {
	decoder := jsontext.NewDecoder(bytes.NewReader(raw))
	if _, err := decoder.ReadValue(); err != nil {
		return status.Error(codes.InvalidArgument, "invalid JSON request body")
	}
	if _, err := decoder.ReadValue(); err != io.EOF {
		return status.Error(codes.InvalidArgument, "expected a single JSON request body")
	}
	l := locator{unmarshalOptions(types)}
	l.options.AllowPartial = true // One value at a time.
	switch desc := msg.Descriptor(); {
	case len(fields) > 0:
		parent, field := fieldParent(msg, fields)
		return newBindError(l.field(parent, field, raw, "", 0))
	case !isWellKnown(desc.FullName()):
		if v, ok := l.message(msg, raw, "", 0); ok {
			return newBindError(v)
		}
	default:
		// The body is the JSON form of the type itself.
		if v := wrongValue("", messageType(desc), raw, false); v.Reason == "INVALID_TYPE" {
			return newBindError(v)
		}
	}
	return status.Error(codes.InvalidArgument, "invalid ProtoJSON request body")
}

func unmarshalBody(msg proto.Message, raw []byte, fields []protoreflect.FieldDescriptor, types typeResolver) error {
	options := unmarshalOptions(types)
	if len(fields) == 0 {
		if err := options.Unmarshal(raw, msg); err != nil {
			return status.Error(codes.InvalidArgument, "invalid ProtoJSON request body")
		}
		return nil
	}
	parent, field := fieldParent(msg.ProtoReflect(), fields)
	decoded := parent.New()
	options.AllowPartial = true // Required siblings are outside the request body.
	switch name := parent.Descriptor().FullName(); {
	case !isWellKnown(name):
		if !jsontext.Value(raw).IsValid() {
			// Only one value may go inside the object built below.
			return status.Error(codes.InvalidArgument, "invalid ProtoJSON request body")
		}
		wrapped := make([]byte, 0, len(raw)+len(field.JSONName())+4)
		wrapped, _ = jsontext.AppendQuote(append(wrapped, '{'), field.JSONName())
		raw = append(append(append(wrapped, ':'), raw...), '}')
	case selfDescribing(name):
		// The JSON form of these types is the value of the selected field:
		// a wrapper's value, a Struct's fields, a ListValue's values, or one
		// member of a Value, which must be the member the binding selects.
		if name != "google.protobuf.Value" && string(bytes.TrimSpace(raw)) == "null" {
			return nil // A null field stays unset, as it would inside an object.
		}
	default:
		return status.Errorf(codes.Unimplemented, "HTTP body field %q inside %s is not supported", field.Name(), name)
	}
	if err := options.Unmarshal(raw, decoded.Interface()); err != nil {
		return status.Error(codes.InvalidArgument, "invalid ProtoJSON request body")
	}
	if of := field.ContainingOneof(); of != nil && !of.IsSynthetic() {
		if set := decoded.WhichOneof(of); set != nil && set.Number() != field.Number() {
			return status.Error(codes.InvalidArgument, "invalid ProtoJSON request body")
		}
	}
	if decoded.Has(field) {
		parent.Set(field, decoded.Get(field))
	}
	return nil
}

// isWellKnown reports a google.protobuf type whose ProtoJSON form is not a
// plain object of its fields.
func isWellKnown(name protoreflect.FullName) bool {
	switch name {
	case "google.protobuf.Any", "google.protobuf.Timestamp", "google.protobuf.Duration",
		"google.protobuf.FieldMask", "google.protobuf.Empty":
		return true
	}
	return selfDescribing(name)
}

// selfDescribing reports a well-known type whose JSON form is the value of
// one of its fields.
func selfDescribing(name protoreflect.FullName) bool {
	switch name {
	case "google.protobuf.Struct", "google.protobuf.ListValue", "google.protobuf.Value",
		"google.protobuf.StringValue", "google.protobuf.BytesValue", "google.protobuf.BoolValue",
		"google.protobuf.Int32Value", "google.protobuf.UInt32Value", "google.protobuf.Int64Value",
		"google.protobuf.UInt64Value", "google.protobuf.FloatValue", "google.protobuf.DoubleValue":
		return true
	}
	return false
}
