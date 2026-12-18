// Package fieldpath resolves protobuf field paths used by HTTP bindings.
// protoc-gen-go-trans keeps a copy in proto/internal/fieldpath, which a test
// there keeps identical to this one.
package fieldpath

import (
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// Lookup resolves each path segment by its proto name, then by its JSON name.
// It returns nil if a field is missing or an intermediate field is not a singular message.
func Lookup(message protoreflect.MessageDescriptor, path string) []protoreflect.FieldDescriptor {
	var fields []protoreflect.FieldDescriptor
	for {
		if message == nil {
			return nil
		}
		name, rest, more := strings.Cut(path, ".")
		field := message.Fields().ByName(protoreflect.Name(name))
		if field == nil {
			field = message.Fields().ByJSONName(name)
		}
		if field == nil {
			return nil
		}
		fields = append(fields, field)
		if !more {
			return fields
		}
		if field.IsList() || field.IsMap() {
			return nil
		}
		message, path = field.Message(), rest
	}
}
