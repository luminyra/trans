package rest

import (
	"cmp"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// Every browser binding uses the same ProtoJSON options: responses include
// fields with default values, and requests ignore unknown fields so that
// clients may run ahead of the server's schema.
var (
	responseOptions = protojson.MarshalOptions{EmitUnpopulated: true}
	requestOptions  = protojson.UnmarshalOptions{DiscardUnknown: true}
)

// typeResolver finds the message types of google.protobuf.Any values in
// ProtoJSON. Bindings built from descriptors at run time resolve them
// against those descriptors; nil uses protoregistry.GlobalTypes.
type typeResolver interface {
	protoregistry.MessageTypeResolver
	protoregistry.ExtensionTypeResolver
}

// marshalOptions returns responseOptions with types as the resolver.
func marshalOptions(types typeResolver) protojson.MarshalOptions {
	o := responseOptions
	o.Resolver = types
	return o
}

// unmarshalOptions returns requestOptions with types as the resolver.
func unmarshalOptions(types typeResolver) protojson.UnmarshalOptions {
	o := requestOptions
	o.Resolver = types
	return o
}

// marshalResponse encodes msg, or the response_body field that fields, as
// resolved at registration, selects.
func marshalResponse(msg proto.Message, fields []protoreflect.FieldDescriptor, types typeResolver) ([]byte, error) {
	if len(fields) == 0 {
		return marshalOptions(types).Marshal(msg)
	}
	parent := msg.ProtoReflect()
	for _, field := range fields[:len(fields)-1] {
		if !parent.Has(field) {
			return []byte("null"), nil
		}
		parent = parent.Get(field).Message()
	}
	field := fields[len(fields)-1]
	if field.HasPresence() && !parent.Has(field) {
		return []byte("null"), nil
	}
	return appendField(nil, field, parent.Get(field), types)
}

// appendField encodes one field value as ProtoJSON. Messages use protojson;
// scalars, lists and maps are encoded directly so a projection costs only
// the selected value.
func appendField(b []byte, field protoreflect.FieldDescriptor, v protoreflect.Value, types typeResolver) ([]byte, error) {
	var err error
	switch {
	case field.IsList():
		list := v.List()
		b = append(b, '[')
		for i := range list.Len() {
			if i > 0 {
				b = append(b, ',')
			}
			if b, err = appendSingular(b, field, list.Get(i), types); err != nil {
				return nil, err
			}
		}
		return append(b, ']'), nil
	case field.IsMap():
		m := v.Map()
		keys := make([]protoreflect.MapKey, 0, m.Len())
		m.Range(func(k protoreflect.MapKey, _ protoreflect.Value) bool {
			keys = append(keys, k)
			return true
		})
		slices.SortFunc(keys, compareMapKeys)
		b = append(b, '{')
		for i, k := range keys {
			if i > 0 {
				b = append(b, ',')
			}
			if b, err = appendString(b, k.String()); err != nil {
				return nil, err
			}
			b = append(b, ':')
			if b, err = appendSingular(b, field.MapValue(), m.Get(k), types); err != nil {
				return nil, err
			}
		}
		return append(b, '}'), nil
	default:
		return appendSingular(b, field, v, types)
	}
}

// compareMapKeys orders keys as protojson does: false before true, integers
// numerically and strings lexically.
func compareMapKeys(a, b protoreflect.MapKey) int {
	switch x := a.Interface().(type) {
	case bool:
		y := b.Bool()
		if x == y {
			return 0
		} else if !x {
			return -1
		}
		return 1
	case int32, int64:
		return cmp.Compare(a.Int(), b.Int())
	case uint32, uint64:
		return cmp.Compare(a.Uint(), b.Uint())
	default:
		return cmp.Compare(a.String(), b.String())
	}
}

func appendSingular(b []byte, field protoreflect.FieldDescriptor, v protoreflect.Value, types typeResolver) ([]byte, error) {
	switch field.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return marshalOptions(types).MarshalAppend(b, v.Message().Interface())
	case protoreflect.StringKind:
		return appendString(b, v.String())
	case protoreflect.BoolKind:
		return strconv.AppendBool(b, v.Bool()), nil
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return strconv.AppendInt(b, v.Int(), 10), nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return strconv.AppendUint(b, v.Uint(), 10), nil
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		// ProtoJSON quotes 64-bit integers, which exceed JavaScript's exact range.
		return append(strconv.AppendInt(append(b, '"'), v.Int(), 10), '"'), nil
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return append(strconv.AppendUint(append(b, '"'), v.Uint(), 10), '"'), nil
	case protoreflect.FloatKind:
		return appendFloat(b, v.Float(), 32), nil
	case protoreflect.DoubleKind:
		return appendFloat(b, v.Float(), 64), nil
	case protoreflect.BytesKind:
		return append(base64.StdEncoding.AppendEncode(append(b, '"'), v.Bytes()), '"'), nil
	case protoreflect.EnumKind:
		enum := field.Enum()
		if enum.FullName() == "google.protobuf.NullValue" {
			return append(b, "null"...), nil
		}
		if value := enum.Values().ByNumber(v.Enum()); value != nil {
			return append(append(append(b, '"'), value.Name()...), '"'), nil
		}
		return strconv.AppendInt(b, int64(v.Enum()), 10), nil
	}
	return nil, fmt.Errorf("unsupported field kind %v", field.Kind())
}

// appendString follows protojson: invalid UTF-8 is an error, and quotes,
// backslashes and control characters are escaped.
func appendString(b []byte, s string) ([]byte, error) {
	b = append(b, '"')
	start := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c >= utf8.RuneSelf {
			r, n := utf8.DecodeRuneInString(s[i:])
			if r == utf8.RuneError && n == 1 {
				return nil, errors.New("invalid UTF-8 in string field")
			}
			i += n
			continue
		}
		if c >= ' ' && c != '"' && c != '\\' {
			i++
			continue
		}
		b = append(b, s[start:i]...)
		switch c {
		case '"', '\\':
			b = append(b, '\\', c)
		case '\b':
			b = append(b, '\\', 'b')
		case '\f':
			b = append(b, '\\', 'f')
		case '\n':
			b = append(b, '\\', 'n')
		case '\r':
			b = append(b, '\\', 'r')
		case '\t':
			b = append(b, '\\', 't')
		default:
			const hex = "0123456789abcdef"
			b = append(b, '\\', 'u', '0', '0', hex[c>>4], hex[c&0xf])
		}
		i++
		start = i
	}
	return append(append(b, s[start:]...), '"'), nil
}

// appendFloat matches protojson's number formatting.
func appendFloat(b []byte, n float64, bits int) []byte {
	switch {
	case math.IsNaN(n):
		return append(b, `"NaN"`...)
	case math.IsInf(n, 1):
		return append(b, `"Infinity"`...)
	case math.IsInf(n, -1):
		return append(b, `"-Infinity"`...)
	}
	format := byte('f')
	if abs := math.Abs(n); abs != 0 {
		if bits == 64 && (abs < 1e-6 || abs >= 1e21) || bits == 32 && (float32(abs) < 1e-6 || float32(abs) >= 1e21) {
			format = 'e'
		}
	}
	b = strconv.AppendFloat(b, n, format, -1, bits)
	if format == 'e' {
		// Shorten a two-digit negative exponent such as e-07 to e-7.
		if n := len(b); n >= 4 && b[n-4] == 'e' && b[n-3] == '-' && b[n-2] == '0' {
			b[n-2] = b[n-1]
			b = b[:n-1]
		}
	}
	return b
}
