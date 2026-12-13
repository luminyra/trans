package route

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	_ "google.golang.org/protobuf/types/known/timestamppb"
)

func fieldMessage(t *testing.T) protoreflect.MessageDescriptor {
	t.Helper()
	field := func(name string, n int32, typ descriptorpb.FieldDescriptorProto_Type, typeName string, label descriptorpb.FieldDescriptorProto_Label) *descriptorpb.FieldDescriptorProto {
		f := &descriptorpb.FieldDescriptorProto{Name: new(name), Number: new(n), Type: typ.Enum(), Label: label.Enum(), JsonName: new(name)}
		if typeName != "" {
			f.TypeName = new(typeName)
		}
		return f
	}
	optional, repeated := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL, descriptorpb.FieldDescriptorProto_LABEL_REPEATED
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: new("route_field_test.proto"), Package: new("routetest"), Syntax: new("proto3"),
		Dependency: []string{"google/protobuf/timestamp.proto"},
		MessageType: []*descriptorpb.DescriptorProto{{
			Name: new("Request"),
			Field: []*descriptorpb.FieldDescriptorProto{
				field("id", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", optional),
				field("ids", 2, descriptorpb.FieldDescriptorProto_TYPE_STRING, "", repeated),
				field("at", 3, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".google.protobuf.Timestamp", optional),
				field("child", 4, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".routetest.Request", optional),
			},
		}},
	}, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	return file.Messages().Get(0)
}

func TestCheckPathField(t *testing.T) {
	msg := fieldMessage(t)
	for _, tc := range []struct {
		name, err string
	}{
		{"id", ""}, {"at", ""}, {"ids", "repeated"}, {"child", "well-known"},
	} {
		err := CheckPathField([]protoreflect.FieldDescriptor{msg.Fields().ByName(protoreflect.Name(tc.name))})
		if (err == nil) != (tc.err == "") || err != nil && !strings.Contains(err.Error(), tc.err) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
	if CheckPathField(nil) == nil {
		t.Error("accepted an unknown field")
	}
}
