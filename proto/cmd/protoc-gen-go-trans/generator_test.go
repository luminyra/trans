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

func custom(kind, path string) *annotations.HttpRule {
	return &annotations.HttpRule{Pattern: &annotations.HttpRule_Custom{Custom: &annotations.CustomHttpPattern{Kind: kind, Path: path}}}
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
			"client := NewOrderServiceClient(gw.Conn())", "Bindings: []rest.Binding{",
			`rest.Unary("GET /orders/{id}", client.Get)`,
			`rest.SSE("GET /orders/{id}/events", client.Watch, (*Msg).GetId, rest.Resume("after_id"))`,
			`rest.WebSocket("GET /chat", client.Chat)`,
		}, nil},
		{"sse", []*descriptorpb.MethodDescriptorProto{rpc("Watch", false, true, &transv1.SSEBinding{Path: "/events"})}, []string{`rest.SSE("GET /events", client.Watch, nil)`}, []string{"rest.Unary(", "rest.WebSocket("}},
		{"sse templates", []*descriptorpb.MethodDescriptorProto{
			rpc("Watch", false, true, &transv1.SSEBinding{Path: "/orders/{id}:watch", ResumeField: "payload_info.after_id"}),
			rpc("Tail", false, true, &transv1.SSEBinding{Path: "/v1/{id=shelves/*}/events/*"}),
		}, []string{
			`rest.SSE("GET /orders/{id}:watch", client.Watch, nil, rest.Resume("payload_info.after_id"))`,
			`rest.SSE("GET /v1/{id=shelves/*}/events/*", client.Tail, nil)`,
		}, nil},
		{"stream", []*descriptorpb.MethodDescriptorProto{watch, chat}, []string{"client.Watch", "client.Chat"}, []string{"rest.Unary("}},
		{"http streams", []*descriptorpb.MethodDescriptorProto{
			rpc("Tail", false, true, get("/orders/{id}/log"), &transv1.SSEBinding{Path: "/orders/{id}/log/events"}),
			rpc("Upload", true, false, post("/orders/{id}/files", "*")),
		}, []string{
			`rest.ServerStream("GET /orders/{id}/log", client.Tail)`,
			`rest.SSE("GET /orders/{id}/log/events", client.Tail, nil)`,
			`rest.ClientStream("POST /orders/{id}/files", client.Upload, rest.Body("*"))`,
		}, []string{"rest.Unary("}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := compile(t, tc.methods...)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range append(tc.want,
				`rest "github.com/luminyra/trans/rest"`,
				"func RegisterOrderServiceTrans(gw *rest.Gateway, impl OrderServiceServer) error",
				"if impl == nil", "return gw.Register(rest.Service{", `"orders.v1.OrderService"`,
				"func(s grpc.ServiceRegistrar) { RegisterOrderServiceServer(s, impl) }",
			) {
				if !strings.Contains(out, s) {
					t.Errorf("missing %q in generated code", s)
				}
			}
			for _, s := range append(tc.absent, `"reflect"`, "[]rest.Route", "RegisterService(") {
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
		{"ws wildcard", true, true, []proto.Message{&transv1.WebSocketBinding{Path: "/ws/*"}}, "unsupported"},
		{"message path field", false, true, []proto.Message{&transv1.SSEBinding{Path: "/{payload_info}"}}, "well-known value type"},
		{"cursor not string", false, true, []proto.Message{&transv1.SSEBinding{Path: "/", ResumeField: "count"}}, "resume_field"},
		{"cursor unknown", false, true, []proto.Message{&transv1.SSEBinding{Path: "/", ResumeField: "payload_info.missing"}}, "resume_field"},
		{"nested cursor in path", false, true, []proto.Message{&transv1.SSEBinding{Path: "/{payloadInfo.id}", ResumeField: "payload_info.id"}}, "duplicate"},
		{"overlapping routes", false, true, []proto.Message{get("/orders/{id}/events"), &transv1.SSEBinding{Path: "/orders/{id}/events"}}, "conflicts with"},
		{"custom any method", false, false, []proto.Message{custom("*", "/x")}, `"*" is not supported`},
		{"custom lowercase method", false, false, []proto.Message{custom("get", "/x")}, "must be uppercase"},
		{"custom invalid method", false, false, []proto.Message{custom("BAD METHOD", "/x")}, "invalid custom HTTP method"},
		{"no path field", false, true, []proto.Message{&transv1.SSEBinding{Path: "/{other}"}}, "unknown field"},
		{"repeated path field", false, true, []proto.Message{&transv1.SSEBinding{Path: "/{tags}"}}, "must not be repeated"},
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
			if err != nil || !strings.Contains(out, `"GET /events/{`+path+`}", client.Watch, (*Msg).GetAfterId, rest.Resume("afterId")`) {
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
	_, err := compile(t, rpc("List", false, false, unary), rpc("Watch", false, true, &transv1.SSEBinding{Path: "/v1/orders/{id}/events"}))
	if err == nil || !strings.Contains(err.Error(), "orders.v1.OrderService.Watch") ||
		!strings.Contains(err.Error(), "conflicts with /v1/{id=orders/*}/events of orders.v1.OrderService.List") {
		t.Fatalf("overlapping bindings in one file: %v", err)
	}
	// A more specific route coexists with a general one, as at run time,
	// and a route with a custom verb never overlaps one without.
	for _, pair := range [][2]string{{"/orders/{id}", "/orders/current"}, {"/orders/{id}", "/orders/{id}:cancel"}} {
		out, err := compile(t, rpc("Get", false, false, get(pair[0])), rpc("Current", false, false, get(pair[1])))
		if err != nil || !strings.Contains(out, `"rest: nil implementation for orders.v1.OrderService"`) {
			t.Fatalf("%s and %s: %v", pair[0], pair[1], err)
		}
	}
	if _, err := compile(t, rpc("Get", false, false, get("/orders/{id}/items")), rpc("Current", false, false, get("/orders/current/{id}"))); err == nil ||
		!strings.Contains(err.Error(), "conflicts with") {
		t.Fatalf("ambiguous routes: %v", err)
	}
	// Different methods on one path do not conflict.
	if _, err := compile(t, rpc("List", false, false, get("/orders")), rpc("Create", false, false, post("/orders", "*"))); err != nil {
		t.Fatal(err)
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
	if err != nil || !strings.Contains(out, `rest.Unary("POST /orders/{id}", client.Update, rest.Body("tags"), rest.ResponseBody("count"))`) ||
		!strings.Contains(out, `rest.Unary("GET /order/{id}", client.Update)`) {
		t.Fatal(out, err)
	}
	for _, tc := range []struct {
		name, path, request, response, want string
	}{
		{"unknown capture", "/orders/{unknown}", "", "", "unknown field"},
		{"repeated capture", "/orders/{tags}", "", "", "must not be repeated"},
		{"scalar parent", "/orders/{count.nested}", "", "", "unknown field"},
		{"repeated parent", "/orders/{tags.nested}", "", "", "unknown field"},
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
