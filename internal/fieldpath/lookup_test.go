package fieldpath

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestLookup(t *testing.T) {
	file := new(descriptorpb.FileDescriptorProto)
	object := new(structpb.Struct)
	for _, tc := range []struct {
		msg        proto.Message
		path, leaf string
	}{
		{file, "options.java_package", "java_package"},
		{file, "options.javaPackage", "java_package"},
		{file, "messageType", "message_type"},
		{object, "fields", "fields"},
		{file, "message_type.name", ""},
		{object, "fields.key", ""},
		{file, "name.value", ""},
		{file, "unknown", ""},
	} {
		t.Run(tc.path, func(t *testing.T) {
			fields := Lookup(tc.msg.ProtoReflect().Descriptor(), tc.path)
			if tc.leaf == "" {
				if fields != nil {
					t.Errorf("unexpected path %v", fields)
				}
				return
			}
			if len(fields) == 0 || string(fields[len(fields)-1].Name()) != tc.leaf {
				t.Errorf("resolved %v, want leaf %q", fields, tc.leaf)
			}
		})
	}
}
