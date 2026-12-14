package rest

import (
	"encoding/base64"
	"encoding/json/jsontext"
	"strconv"
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/reflect/protoreflect"
)

func setHTTPField(msg protoreflect.Message, fields []protoreflect.FieldDescriptor, values []string) error {
	parent, field := fieldParent(msg, fields)
	if len(values) == 0 || field.IsMap() || (!field.IsList() && len(values) != 1) {
		return violation("INVALID_VALUE", string(field.Name()), "has an invalid value")
	}
	dst := parent.NewField(field)
	if field.IsList() {
		list := dst.List()
		for _, text := range values {
			value, err := parseFieldValue(field, text, list.NewElement())
			if err != nil {
				return err
			}
			list.Append(value)
		}
	} else {
		var err error
		dst, err = parseFieldValue(field, values[0], dst)
		if err != nil {
			return err
		}
	}
	parent.Set(field, dst)
	return nil
}

func setHTTPMap(msg protoreflect.Message, fields []protoreflect.FieldDescriptor, key string, values []string) error {
	parent, field := fieldParent(msg, fields)
	if !field.IsMap() || len(values) != 1 {
		return violation("INVALID_VALUE", string(field.Name()), "has an invalid value")
	}
	k, err := parseFieldValue(field.MapKey(), key, protoreflect.Value{})
	if err != nil {
		return err
	}
	dst := parent.Mutable(field).Map()
	if dst.Has(k.MapKey()) {
		return violation("DUPLICATE_PARAMETER", string(field.Name()), "is given more than once")
	}
	value, err := parseFieldValue(field.MapValue(), values[0], dst.NewValue())
	if err != nil {
		return err
	}
	dst.Set(k.MapKey(), value)
	return nil
}

func fieldParent(msg protoreflect.Message, fields []protoreflect.FieldDescriptor) (protoreflect.Message, protoreflect.FieldDescriptor) {
	last := len(fields) - 1
	for _, field := range fields[:last] {
		msg = msg.Mutable(field).Message()
	}
	return msg, fields[last]
}

// jsonNumber splits a JSON number into its sign, integer digits, fraction
// digits and exponent. It reports false for anything else, such as a leading
// plus sign, leading zeros or a missing digit.
func jsonNumber(s string) (sign, whole, frac, exp string, ok bool) {
	i := 0
	if i < len(s) && s[i] == '-' {
		i++
	}
	sign = s[:i]
	start := i
	if i < len(s) && s[i] == '0' {
		i++
	} else {
		for i < len(s) && '0' <= s[i] && s[i] <= '9' {
			i++
		}
	}
	if i == start {
		return "", "", "", "", false
	}
	whole = s[start:i]
	if i < len(s) && s[i] == '.' {
		i++
		begin := i
		for i < len(s) && '0' <= s[i] && s[i] <= '9' {
			i++
		}
		if i == begin {
			return "", "", "", "", false
		}
		frac = s[begin:i]
	}
	if i < len(s) && (s[i] == 'e' || s[i] == 'E') {
		i++
		begin := i
		if i < len(s) && (s[i] == '+' || s[i] == '-') {
			i++
		}
		digits := i
		for i < len(s) && '0' <= s[i] && s[i] <= '9' {
			i++
		}
		if i == digits {
			return "", "", "", "", false
		}
		exp = s[begin:i]
	}
	return sign, whole, frac, exp, i == len(s)
}

// integerText rewrites an integral ProtoJSON number, such as 1.5e3, as plain
// decimal digits so that it stays exact above 2^53. It returns "" otherwise.
func integerText(s string, mapKey bool) string {
	if mapKey {
		return s // Map keys are decimal integers; their spelling is independent of JSON numbers.
	}
	sign, whole, frac, expText, ok := jsonNumber(s)
	switch {
	case !ok:
		return ""
	case frac == "" && expText == "" && (sign == "" || whole != "0"):
		return s // Already plain digits: the common case allocates nothing.
	}
	digits := strings.TrimLeft(whole+frac, "0")
	if digits == "" {
		return "0"
	}
	var exp int64
	if expText != "" {
		var err error
		if exp, err = strconv.ParseInt(expText, 10, 32); err != nil {
			return ""
		}
	}
	trimmed := strings.TrimRight(digits, "0")
	zeros := exp - int64(len(frac)) + int64(len(digits)-len(trimmed))
	if zeros < 0 || int64(len(trimmed))+zeros > 20 {
		return ""
	}
	return sign + trimmed + strings.Repeat("0", int(zeros))
}

func isJSONNumber(s string) bool {
	_, _, _, _, ok := jsonNumber(s)
	return ok
}

func parseFieldValue(field protoreflect.FieldDescriptor, text string, dst protoreflect.Value) (protoreflect.Value, error) {
	var value protoreflect.Value
	var err error
	mapKey := field.ContainingMessage().IsMapEntry() && field.Number() == 1
	switch field.Kind() {
	case protoreflect.StringKind:
		if utf8.ValidString(text) {
			return protoreflect.ValueOfString(text), nil
		}
	case protoreflect.BoolKind:
		var b bool
		b, err = strconv.ParseBool(text)
		if !mapKey || text == "true" || text == "false" {
			value = protoreflect.ValueOfBool(b)
		}
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		var n int64
		n, err = strconv.ParseInt(integerText(text, mapKey), 10, 32)
		value = protoreflect.ValueOfInt32(int32(n))
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		var n int64
		n, err = strconv.ParseInt(integerText(text, mapKey), 10, 64)
		value = protoreflect.ValueOfInt64(n)
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		var n uint64
		n, err = strconv.ParseUint(integerText(text, mapKey), 10, 32)
		value = protoreflect.ValueOfUint32(uint32(n))
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		var n uint64
		n, err = strconv.ParseUint(integerText(text, mapKey), 10, 64)
		value = protoreflect.ValueOfUint64(n)
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		if isJSONNumber(text) || text == "Infinity" || text == "-Infinity" || text == "NaN" {
			var n float64
			if field.Kind() == protoreflect.FloatKind {
				n, err = strconv.ParseFloat(text, 32)
				value = protoreflect.ValueOfFloat32(float32(n))
			} else {
				n, err = strconv.ParseFloat(text, 64)
				value = protoreflect.ValueOfFloat64(n)
			}
		}
	case protoreflect.BytesKind:
		enc := base64.StdEncoding
		if strings.ContainsAny(text, "-_") {
			enc = base64.URLEncoding
		}
		if len(text)%4 != 0 {
			enc = enc.WithPadding(base64.NoPadding)
		}
		var b []byte
		b, err = enc.DecodeString(text)
		value = protoreflect.ValueOfBytes(b)
	case protoreflect.EnumKind:
		if named := field.Enum().Values().ByName(protoreflect.Name(text)); named != nil {
			return protoreflect.ValueOfEnum(named.Number()), nil
		}
		var n int64
		n, err = strconv.ParseInt(text, 10, 32)
		value = protoreflect.ValueOfEnum(protoreflect.EnumNumber(n))
	case protoreflect.MessageKind, protoreflect.GroupKind:
		err = parseMessage(text, dst.Message())
		value = dst
	}
	if err != nil || !value.IsValid() {
		return protoreflect.Value{}, wrongText(field, text)
	}
	return value, nil
}

// wrongText describes a path or query value that field does not take. Text
// has no JSON type, so only a number or a boolean that does not read as one
// is a matter of type.
func wrongText(field protoreflect.FieldDescriptor, text string) error {
	name := string(field.Name())
	switch want := jsonType(field); {
	case want == "number" && !isNumberText(text), want == "boolean" && text != "true" && text != "false":
		return newBindError(typeMismatch(name, want))
	}
	return newBindError(invalidValue(name))
}

func parseMessage(text string, msg protoreflect.Message) error {
	var raw []byte
	switch msg.Descriptor().FullName() {
	case "google.protobuf.Timestamp", "google.protobuf.Duration", "google.protobuf.FieldMask",
		"google.protobuf.StringValue", "google.protobuf.BytesValue", "google.protobuf.Int32Value",
		"google.protobuf.UInt32Value", "google.protobuf.Int64Value", "google.protobuf.UInt64Value",
		"google.protobuf.FloatValue", "google.protobuf.DoubleValue":
		raw, _ = jsontext.AppendQuote(nil, text)
	case "google.protobuf.BoolValue":
		// A BoolValue's ProtoJSON representation is a bare boolean.
		b, err := strconv.ParseBool(text)
		if err != nil {
			return err
		}
		raw = strconv.AppendBool(nil, b)
	default:
		raw = []byte(text)
	}
	return requestOptions.Unmarshal(raw, msg.Interface())
}
