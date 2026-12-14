package rest

import (
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luminyra/trans"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// boundViolation binds a request and returns its single violation as
// "field: reason: message", or the status message without one.
func boundViolation(t *testing.T, msg proto.Message, r *http.Request, body string, path map[string]string) string {
	t.Helper()
	err := bindRequest(msg, r, path, testRule(t, msg, body, "", path))
	if err == nil {
		return ""
	}
	st := status.Convert(err)
	if st.Code() != codes.InvalidArgument {
		t.Fatalf("status %v", err)
	}
	p := trans.Public(err)
	for _, detail := range st.Details() {
		bad := detail.(*errdetails.BadRequest)
		v := bad.FieldViolations[0]
		if p.Code != trans.InvalidArgument || p.Message != st.Message() || len(p.Details) != 1 {
			t.Fatalf("problem %+v", p)
		}
		return v.Field + ": " + v.Reason + ": " + v.Description
	}
	return st.Message()
}

func TestBodyViolations(t *testing.T) {
	file := func() proto.Message { return new(descriptorpb.FileDescriptorProto) }
	const generic = "invalid ProtoJSON request body"
	for _, tc := range []struct {
		msg              func() proto.Message
		body, json, want string
	}{
		{file, "*", `{"name":1}`, "name: INVALID_TYPE: must be a string"},
		{file, "*", `{"x":1,"package":{}}`, "package: INVALID_TYPE: must be a string"},
		{file, "*", `{"options":{"javaPackage":true}}`, "options.javaPackage: INVALID_TYPE: must be a string"},
		{file, "*", `{"options":{"java_multiple_files":"yes"}}`, "options.java_multiple_files: INVALID_TYPE: must be a boolean"},
		{file, "*", `{"options":[]}`, "options: INVALID_TYPE: must be an object"},
		{file, "*", `{"publicDependency":1}`, "publicDependency: INVALID_TYPE: must be an array"},
		{file, "*", `{"publicDependency":[1,"2","x"]}`, "publicDependency[2]: INVALID_TYPE: must be a number"},
		{file, "*", `{"publicDependency":[1,1.5]}`, "publicDependency[1]: INVALID_VALUE: has an invalid value"},
		{file, "*", `{"messageType":[{},{"field":[{"number":{}}]}]}`, "messageType[1].field[0].number: INVALID_TYPE: must be a number"},
		{file, "*", `{"messageType":[null]}`, "messageType[0]: INVALID_TYPE: must be an object"},
		{file, "*", `{"options":{"optimizeFor":1.5}}`, "options.optimizeFor: INVALID_VALUE: has an invalid value"},
		{file, "*", `{"options":{"optimizeFor":[]}}`, "options.optimizeFor: INVALID_TYPE: must be a string"},
		{file, "*", `[]`, ": INVALID_TYPE: request body must be an object"},
		{file, "*", `{"name":"a","name":"b"}`, "invalid JSON request body"},
		{file, "*", `{"name":"a","sourceContext":1,"javaPackage":"x"}`, ""},
		{file, "options", `{"javaPackage":1}`, "javaPackage: INVALID_TYPE: must be a string"},
		{file, "options", `"x"`, ": INVALID_TYPE: request body must be an object"},
		{file, "dependency", `["a",2]`, "[1]: INVALID_TYPE: must be a string"},
		{file, "name", `2`, ": INVALID_TYPE: request body must be a string"},
		{func() proto.Message { return new(wrapperspb.Int64Value) }, "*", `true`, ": INVALID_TYPE: request body must be a number"},
		{func() proto.Message { return new(wrapperspb.Int64Value) }, "*", `"x"`, ": INVALID_TYPE: request body must be a number"},
		{func() proto.Message { return new(wrapperspb.Int32Value) }, "*", `1e30`, generic},
		{func() proto.Message { return new(structpb.Struct) }, "*", `1`, ": INVALID_TYPE: request body must be an object"},
		{func() proto.Message { return new(structpb.ListValue) }, "*", `{}`, ": INVALID_TYPE: request body must be an array"},
		{func() proto.Message { return new(timestamppb.Timestamp) }, "*", `"x"`, generic},
		{func() proto.Message { return new(structpb.Struct) }, "fields", `1`, ": INVALID_TYPE: request body must be an object"},
		{func() proto.Message { return new(structpb.Value) }, "list_value", `1`, ": INVALID_TYPE: request body must be an array"},
	} {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.json))
		if got := boundViolation(t, tc.msg(), r, tc.body, nil); got != tc.want {
			t.Errorf("body %q %s: %q, want %q", tc.body, tc.json, got, tc.want)
		}
	}
	// Nesting beyond the limit is reported where the search stops.
	deep := strings.Repeat(`{"nestedType":[`, 20) + `{"name":1}` + strings.Repeat(`]}`, 20)
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(deep))
	if got := boundViolation(t, new(descriptorpb.DescriptorProto), r, "*", nil); !strings.Contains(got, "INVALID_VALUE") {
		t.Error(got)
	}
}

func TestParameterViolations(t *testing.T) {
	file := func() proto.Message { return new(descriptorpb.FileDescriptorProto) }
	for _, tc := range []struct {
		query, body string
		path        map[string]string
		want        string
	}{
		{"publicDependency=x", "", nil, "publicDependency: INVALID_TYPE: must be a number"},
		{"public_dependency=1.5", "", nil, "public_dependency: INVALID_VALUE: has an invalid value"},
		{"options.javaMultipleFiles=yes", "", nil, "options.javaMultipleFiles: INVALID_TYPE: must be a boolean"},
		{"options.optimize_for=FAST", "", nil, "options.optimize_for: INVALID_VALUE: has an invalid value"},
		{"", "", map[string]string{"options.java_multiple_files": "2"}, "options.java_multiple_files: INVALID_TYPE: must be a boolean"},
		{"name=a&name=b", "", nil, "name: DUPLICATE_PARAMETER: is given more than once"},
		{"name[x=a", "", nil, "name[x: INVALID_FORMAT: has an invalid format"},
		{"name[x]=a", "", nil, "name[x]: INVALID_VALUE: has an invalid value"},
		{"options=a", "options.java_package", nil, "options: CONFLICTS_WITH_BODY: is part of the request body"},
		{"options={}&options.javaPackage=a", "", nil, "options.javaPackage: CONFLICTS_WITH: conflicts with options"},
	} {
		r := httptest.NewRequest(http.MethodGet, "/?"+tc.query, nil)
		if got := boundViolation(t, file(), r, tc.body, tc.path); got != tc.want {
			t.Errorf("%s %v: %q, want %q", tc.query, tc.path, got, tc.want)
		}
	}
	r := httptest.NewRequest(http.MethodGet, "/?%zz", nil)
	if got := boundViolation(t, file(), r, "", nil); got != "invalid query string" {
		t.Error(got)
	}
	r = httptest.NewRequest(http.MethodGet, "/?string_value=a&number_value=1", nil)
	if got := boundViolation(t, new(structpb.Value), r, "", nil); got != "kind: CONFLICTING_VALUES: takes only one of its alternatives" {
		t.Error(got)
	}
}

func TestViolationsThroughGateway(t *testing.T) {
	g := New(nil, Options{})
	words := dictionary{
		"veto/INVALID_TYPE": "必须是{type}", "veto/type/number": "数字", "veto/DUPLICATE_PARAMETER": "只能提供一次",
		"veto/format/separator": "；", "veto/format/labelled": "{field}{message}", "field/name": "名称",
	}
	g.opts.RPC.Translator = words
	err := violation("DUPLICATE_PARAMETER", "name", "is given more than once")
	for _, tc := range []struct {
		err  error
		want string
	}{
		{err, "名称只能提供一次"},
		{newBindError(typeMismatch("size", "number")), "size 必须是数字"},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("Accept-Language", "zh-CN")
		g.WriteError(w, r, tc.err)
		var body struct {
			Detail  string `json:"detail"`
			Details []struct {
				FieldViolations []struct {
					Field string `json:"field"`
				} `json:"fieldViolations"`
			} `json:"details"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || w.Code != http.StatusBadRequest || body.Detail != tc.want || len(body.Details) != 1 {
			t.Fatal(err, w.Code, w.Body)
		}
	}
	if st := status.Convert(newBindError(invalidValue("\xff"))); st.Code() != codes.InvalidArgument {
		t.Error(st)
	}
}

func TestMapViolations(t *testing.T) {
	// message Stock { map<string, Stock> parts = 1; map<int32, int32> counts = 2; }
	entry := func(name string, key, value descriptorpb.FieldDescriptorProto_Type, of string) *descriptorpb.DescriptorProto {
		fields := []*descriptorpb.FieldDescriptorProto{
			{Name: new("key"), Number: proto.Int32(1), Type: key.Enum(), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()},
			{Name: new("value"), Number: proto.Int32(2), Type: value.Enum(), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum()},
		}
		if of != "" {
			fields[1].TypeName = new(of)
		}
		return &descriptorpb.DescriptorProto{Name: new(name), Field: fields,
			Options: &descriptorpb.MessageOptions{MapEntry: new(true)}}
	}
	repeated := func(name string, number int32, of string) *descriptorpb.FieldDescriptorProto {
		return &descriptorpb.FieldDescriptorProto{Name: new(name), Number: new(number), TypeName: new(of),
			Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), Label: descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()}
	}
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: new("stock.proto"), Package: new("stock"), Syntax: new("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{
			Name:  new("Stock"),
			Field: []*descriptorpb.FieldDescriptorProto{repeated("parts", 1, ".stock.Stock.PartsEntry"), repeated("counts", 2, ".stock.Stock.CountsEntry")},
			NestedType: []*descriptorpb.DescriptorProto{
				entry("PartsEntry", descriptorpb.FieldDescriptorProto_TYPE_STRING, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, ".stock.Stock"),
				entry("CountsEntry", descriptorpb.FieldDescriptorProto_TYPE_INT32, descriptorpb.FieldDescriptorProto_TYPE_INT32, ""),
			},
		}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	stock := file.Messages().Get(0)
	for json, want := range map[string]string{
		`{"parts":[]}`:                        "parts: INVALID_TYPE: must be an object",
		`{"parts":{"a":{},"b":{"counts":1}}}`: "parts.b.counts: INVALID_TYPE: must be an object",
		`{"counts":{"1":2,"3":"x"}}`:          "counts.3: INVALID_TYPE: must be a number",
		`{"counts":{"x":1}}`:                  "counts.x: INVALID_VALUE: has an invalid value",
	} {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(json))
		if got := boundViolation(t, dynamicpb.NewMessage(stock), r, "*", nil); got != want {
			t.Errorf("%s: %q, want %q", json, got, want)
		}
	}
	for query, want := range map[string]string{
		"counts[x]=1":              "counts[x]: INVALID_TYPE: must be a number",
		"counts[1]=x":              "counts[1]: INVALID_TYPE: must be a number",
		"counts[1]=2&counts[01]=3": "counts[1]: DUPLICATE_PARAMETER: is given more than once",
		"counts=1":                 "counts: INVALID_VALUE: has an invalid value",
	} {
		r := httptest.NewRequest(http.MethodGet, "/?"+query, nil)
		if got := boundViolation(t, dynamicpb.NewMessage(stock), r, "", nil); got != want {
			t.Errorf("%s: %q, want %q", query, got, want)
		}
	}
}

func TestGRPCWebTranslated(t *testing.T) {
	words := dictionary{"trans/UNIMPLEMENTED": "暂不支持此操作", "trans/INTERNAL": "服务器内部错误"}
	g, _ := itemsGateway(t, Options{GRPCWeb: true})
	g.opts.RPC.Translator = words
	header := http.Header{"Accept-Language": {"zh-CN"}, "Authorization": {"Bearer t"}}
	for _, tc := range []struct{ path, want string }{
		{"/dyn.v1.Items/Nope", encodeGRPCMessage("暂不支持此操作")},
		{"/no.Service/Get", encodeGRPCMessage("暂不支持此操作")},
	} {
		_, _, trailer := webCall(t, g, tc.path, grpcWebType, frame(0, nil), header)
		if !strings.Contains(trailer, "grpc-message: "+tc.want+"\r\n") {
			t.Errorf("%s: %q", tc.path, trailer)
		}
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/", nil)
	r.Header.Set("Accept-Language", "zh-CN")
	out := webWriter{w: w, rc: http.NewResponseController(w)}
	g.webStatus(&out, r, status.Error(codes.Internal, "Internal Server Error"), nil)
	if body := w.Body.String(); !strings.Contains(body, encodeGRPCMessage("服务器内部错误")) {
		t.Errorf("%q", body)
	}
}
