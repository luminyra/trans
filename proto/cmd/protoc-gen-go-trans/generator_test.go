package main

import (
	"strings"
	"testing"

	transv1 "github.com/luminyra/trans/proto/trans/v1"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"
)

func rpc(name string, client, server bool, options ...proto.Message) *descriptorpb.MethodDescriptorProto {
	m := &descriptorpb.MethodDescriptorProto{
		Name: new(name), InputType: new(".orders.v1.Msg"), OutputType: new(".orders.v1.Msg"),
		ClientStreaming: new(client), ServerStreaming: new(server), Options: &descriptorpb.MethodOptions{},
	}
	for _, option := range options {
		switch value := option.(type) {
		case *transv1.SSEBinding:
			proto.SetExtension(m.Options, transv1.E_Sse, value)
		case *transv1.WebSocketBinding:
			proto.SetExtension(m.Options, transv1.E_Ws, value)
		case *annotations.HttpRule:
			proto.SetExtension(m.Options, annotations.E_Http, value)
		}
	}
	return m
}

func get(path string) *annotations.HttpRule {
	return &annotations.HttpRule{Pattern: &annotations.HttpRule_Get{Get: path}}
}

func post(path, body string) *annotations.HttpRule {
	return &annotations.HttpRule{Pattern: &annotations.HttpRule_Post{Post: path}, Body: body}
}

func compile(t *testing.T, methods ...*descriptorpb.MethodDescriptorProto) (string, error) {
	t.Helper()
	var fields []*descriptorpb.FieldDescriptorProto
	for _, def := range []struct {
		name     string
		kind     descriptorpb.FieldDescriptorProto_Type
		repeated bool
	}{
		{"id", descriptorpb.FieldDescriptorProto_TYPE_STRING, false},
		{"after_id", descriptorpb.FieldDescriptorProto_TYPE_STRING, false},
		{"count", descriptorpb.FieldDescriptorProto_TYPE_INT64, false},
		{"tags", descriptorpb.FieldDescriptorProto_TYPE_STRING, true},
	} {
		f := &descriptorpb.FieldDescriptorProto{
			Name: new(def.name), Number: new(int32(len(fields) + 1)),
			Type: def.kind.Enum(), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
		}
		if def.repeated {
			f.Label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
		}
		fields = append(fields, f)
	}
	fields = append(fields, &descriptorpb.FieldDescriptorProto{
		Name: new("payload_info"), Number: proto.Int32(5),
		Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: new(".orders.v1.Msg"),
		Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(),
	})
	f := &descriptorpb.FileDescriptorProto{
		Name: new("orders/v1/orders.proto"), Package: new("orders.v1"), Syntax: new("proto3"),
		Options:     &descriptorpb.FileOptions{GoPackage: new("example.com/gen/orders/v1;ordersv1")},
		MessageType: []*descriptorpb.DescriptorProto{{Name: new("Msg"), Field: fields}},
		Service:     []*descriptorpb.ServiceDescriptorProto{{Name: new("OrderService"), Method: methods}},
	}
	gen, err := (protogen.Options{}).New(&pluginpb.CodeGeneratorRequest{
		FileToGenerate: []string{f.GetName()}, ProtoFile: []*descriptorpb.FileDescriptorProto{f},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := generate(gen); err != nil {
		return "", err
	}
	resp := gen.Response()
	if resp.Error != nil || len(resp.File) != 1 {
		t.Fatalf("bad plugin response: %s", resp)
	}
	return resp.GetFile()[0].GetContent(), nil
}

func TestGenerate(t *testing.T) {
	http := rpc("Get", false, false, get("/orders/{id}"))
	watch := rpc("Watch", false, true, &transv1.SSEBinding{Path: "/orders/{id}/events", IdField: "id", ResumeField: "after_id"})
	chat := rpc("Chat", true, true, &transv1.WebSocketBinding{Path: "/chat"})
	for _, tc := range []struct {
		name         string
		methods      []*descriptorpb.MethodDescriptorProto
		want, absent []string
	}{
		{"native", []*descriptorpb.MethodDescriptorProto{rpc("Get", false, false)}, nil, []string{"NewOrderServiceClient", "Bindings:"}},
		{"mixed", []*descriptorpb.MethodDescriptorProto{chat, watch, http}, []string{
			"client := NewOrderServiceClient(gw.Conn())", "Bindings: []trans.Binding{",
			`trans.Unary("GET /orders/{id}", client.Get)`,
			`trans.SSE("GET /orders/{id}/events", client.Watch, (*Msg).GetId, trans.Resume("after_id"))`,
			`trans.WebSocket("GET /chat", client.Chat)`,
		}, nil},
		{"sse", []*descriptorpb.MethodDescriptorProto{rpc("Watch", false, true, &transv1.SSEBinding{Path: "/events"})}, []string{`trans.SSE("GET /events", client.Watch, nil)`}, []string{"trans.Unary(", "trans.WebSocket("}},
		{"stream", []*descriptorpb.MethodDescriptorProto{watch, chat}, []string{"client.Watch", "client.Chat"}, []string{"trans.Unary("}},
		{"http streams", []*descriptorpb.MethodDescriptorProto{
			rpc("Tail", false, true, get("/orders/{id}/log"), &transv1.SSEBinding{Path: "/orders/{id}/log/events"}),
			rpc("Upload", true, false, post("/orders/{id}/files", "*")),
		}, []string{
			`trans.ServerStream("GET /orders/{id}/log", client.Tail)`,
			`trans.SSE("GET /orders/{id}/log/events", client.Tail, nil)`,
			`trans.ClientStream("POST /orders/{id}/files", client.Upload, trans.Body("*"))`,
		}, []string{"trans.Unary("}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := compile(t, tc.methods...)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range append(tc.want,
				`trans "github.com/luminyra/trans"`,
				"func RegisterOrderServiceTrans(gw *trans.Gateway, impl OrderServiceServer) error",
				"if impl == nil", "return gw.Register(trans.Service{", `"orders.v1.OrderService"`,
				"func(s grpc.ServiceRegistrar) { RegisterOrderServiceServer(s, impl) }",
			) {
				if !strings.Contains(out, s) {
					t.Errorf("missing %q in generated code", s)
				}
			}
			for _, s := range append(tc.absent, `"reflect"`, "[]trans.Route", "RegisterService(") {
				if strings.Contains(out, s) {
					t.Errorf("unexpected %q in generated code", s)
				}
			}
			if tc.name == "mixed" {
				for _, path := range []string{`"GET /orders/{id}"`, `"GET /orders/{id}/events"`, `"GET /chat"`} {
					if n := strings.Count(out, path); n != 1 {
						t.Errorf("path %s occurs %d times, want once", path, n)
					}
				}
			}
		})
	}
}

func TestRejectBindings(t *testing.T) {
	sse := &transv1.SSEBinding{Path: "/events"}
	ws := &transv1.WebSocketBinding{Path: "/chat"}
	for _, tc := range []struct {
		name           string
		client, server bool
		options        []proto.Message
		want           string
	}{
		{"sse shape", false, false, []proto.Message{sse}, "server-streaming"},
		{"ws shape", false, true, []proto.Message{ws}, "bidirectional"},
		{"http bidi", true, true, []proto.Message{get("/events")}, "use trans.v1.ws"},
		{"http ws", true, true, []proto.Message{ws, get("/events")}, "use trans.v1.ws"},
		{"client stream without body", true, false, []proto.Message{post("/upload", "")}, "requires a google.api.http body"},
		{"sse ws", false, true, []proto.Message{sse, ws}, "choose one"},
		{"bad path", true, true, []proto.Message{&transv1.WebSocketBinding{Path: "missing-slash"}}, "leading /"},
		{"ws dynamic", true, true, []proto.Message{&transv1.WebSocketBinding{Path: "/ws/{id}"}}, "unsupported"},
		{"wildcard", false, true, []proto.Message{&transv1.SSEBinding{Path: "/*"}}, "unsupported"},
		{"explicit template", false, true, []proto.Message{&transv1.SSEBinding{Path: "/{id=orders}"}}, "unsupported"},
		{"no path field", false, true, []proto.Message{&transv1.SSEBinding{Path: "/{other}"}}, "scalar request field"},
		{"repeated path field", false, true, []proto.Message{&transv1.SSEBinding{Path: "/{tags}"}}, "scalar request field"},
		{"duplicate", false, true, []proto.Message{&transv1.SSEBinding{Path: "/{id}/{id}"}}, "duplicate"},
		{"cursor in path", false, true, []proto.Message{&transv1.SSEBinding{Path: "/{id}", ResumeField: "id"}}, "duplicate"},
		{"cursor alias in path", false, true, []proto.Message{&transv1.SSEBinding{Path: "/{afterId}", ResumeField: "after_id"}}, "duplicate"},
		{"id not string", false, true, []proto.Message{&transv1.SSEBinding{Path: "/", IdField: "count"}}, "id_field"},
		{"cursor repeated", false, true, []proto.Message{&transv1.SSEBinding{Path: "/", ResumeField: "tags"}}, "resume_field"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := compile(t, rpc("Watch", tc.client, tc.server, tc.options...))
			if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "orders.v1.OrderService.Watch") {
				t.Fatalf("got %v, want %q and RPC name", err, tc.want)
			}
		})
	}
}

func TestGeneratedBindingFieldNames(t *testing.T) {
	for _, path := range []string{"payload_info.after_id", "payloadInfo.afterId", "payload_info.afterId"} {
		t.Run(path, func(t *testing.T) {
			rule := get("/orders/{" + path + "}")
			rule.Body, rule.ResponseBody = "afterId", "payloadInfo.afterId"
			sse := &transv1.SSEBinding{Path: "/events/{" + path + "}", ResumeField: "afterId", IdField: "afterId"}
			out, err := compile(t, rpc("Get", false, false, rule), rpc("Watch", false, true, sse))
			if err != nil || !strings.Contains(out, `"GET /events/{`+path+`}", client.Watch, (*Msg).GetAfterId, trans.Resume("afterId")`) {
				t.Fatalf("generated bindings: %s, %v", out, err)
			}
		})
	}
}

func TestHTTPBindings(t *testing.T) {
	all := []struct {
		rule   *annotations.HttpRule
		method string
	}{
		{get("/x"), "GET"},
		{&annotations.HttpRule{Pattern: &annotations.HttpRule_Post{Post: "/x"}}, "POST"},
		{&annotations.HttpRule{Pattern: &annotations.HttpRule_Put{Put: "/x"}}, "PUT"},
		{&annotations.HttpRule{Pattern: &annotations.HttpRule_Delete{Delete: "/x"}}, "DELETE"},
		{&annotations.HttpRule{Pattern: &annotations.HttpRule_Patch{Patch: "/x"}}, "PATCH"},
		{&annotations.HttpRule{Pattern: &annotations.HttpRule_Custom{Custom: &annotations.CustomHttpPattern{Kind: "HEAD", Path: "/x"}}}, "HEAD"},
	}
	for _, tc := range all {
		r, err := httpRoute(tc.rule)
		if err != nil || r.method != tc.method || r.pattern.Key() != "/x" {
			t.Errorf("%s => %+v, %v", tc.method, r, err)
		}
	}
	unary := get("/orders")
	unary.AdditionalBindings = []*annotations.HttpRule{get("/v1/{id=orders/*}/events")}
	out, err := compile(t, rpc("List", false, false, unary), rpc("Watch", false, true, &transv1.SSEBinding{Path: "/v1/orders/{id}/events"}))
	if err != nil || !strings.Contains(out, `trans.Unary("GET /v1/{id=orders/*}/events"`) ||
		!strings.Contains(out, `trans.SSE("GET /v1/orders/{id}/events"`) {
		t.Fatalf("overlapping bindings should both reach registration: %s, %v", out, err)
	}
	if _, err := compile(t, rpc("List", false, false, &annotations.HttpRule{})); err == nil {
		t.Fatal("missing HTTP pattern accepted")
	}
}

func TestHTTPBodyAndPathGeneration(t *testing.T) {
	rule := &annotations.HttpRule{
		Pattern: &annotations.HttpRule_Post{Post: "/orders/{id}"},
		Body:    "tags", ResponseBody: "count",
		AdditionalBindings: []*annotations.HttpRule{get("/order/{id}")},
	}
	out, err := compile(t, rpc("Update", false, false, rule))
	if err != nil || !strings.Contains(out, `trans.Unary("POST /orders/{id}", client.Update, trans.Body("tags"), trans.ResponseBody("count"))`) ||
		!strings.Contains(out, `trans.Unary("GET /order/{id}", client.Update)`) {
		t.Fatal(out, err)
	}
	for _, tc := range []struct {
		name, path, request, response, want string
	}{
		{"unknown capture", "/orders/{unknown}", "", "", "scalar request field"},
		{"repeated capture", "/orders/{tags}", "", "", "scalar request field"},
		{"scalar parent", "/orders/{count.nested}", "", "", "scalar request field"},
		{"repeated parent", "/orders/{tags.nested}", "", "", "scalar request field"},
		{"unknown request body", "/orders", "unknown", "", "unknown HTTP request body"},
		{"unknown response field", "/orders", "*", "unknown", "unknown HTTP response body"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := get(tc.path)
			rule.Body, rule.ResponseBody = tc.request, tc.response
			if _, err := compile(t, rpc("Get", false, false, rule)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatal(err)
			}
		})
	}
}
