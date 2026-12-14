package rest

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/luminyra/trans/sse"
	_ "google.golang.org/genproto/googleapis/api/annotations" // registers google/api/annotations.proto
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	reflectionpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	_ "google.golang.org/protobuf/types/known/anypb" // registers google/protobuf/any.proto
)

// itemsFile declares dyn.v1.Items, a service that no Go code is generated
// for. dyn.v1.Note exists only here, so an Any holding it needs the file.
const itemsFile = `
name: "dyn/v1/items.proto"
package: "dyn.v1"
dependency: ["google/api/annotations.proto", "google/protobuf/any.proto"]
syntax: "proto3"
message_type {
  name: "Item"
  field { name: "id" number: 1 type: TYPE_STRING label: LABEL_OPTIONAL json_name: "id" }
  field { name: "count" number: 2 type: TYPE_INT64 label: LABEL_OPTIONAL json_name: "count" }
  field { name: "tags" number: 3 type: TYPE_STRING label: LABEL_REPEATED json_name: "tags" }
  field { name: "extra" number: 4 type: TYPE_MESSAGE type_name: ".google.protobuf.Any" label: LABEL_OPTIONAL json_name: "extra" }
  field { name: "child" number: 5 type: TYPE_MESSAGE type_name: ".dyn.v1.Item" label: LABEL_OPTIONAL json_name: "child" }
}
message_type {
  name: "Note"
  field { name: "text" number: 1 type: TYPE_STRING label: LABEL_OPTIONAL json_name: "text" }
}
service {
  name: "Items"
  method {
    name: "Get" input_type: ".dyn.v1.Item" output_type: ".dyn.v1.Item"
    options { [google.api.http] {
      get: "/v1/items/{id}"
      additional_bindings { post: "/v1/items" body: "*" }
      additional_bindings { get: "/v1/items/{id}/child" response_body: "child" }
    } }
  }
  method {
    name: "Watch" input_type: ".dyn.v1.Item" output_type: ".dyn.v1.Item" server_streaming: true
    options { [google.api.http] { get: "/v1/items/{id}:watch" } }
  }
  method {
    name: "Collect" input_type: ".dyn.v1.Item" output_type: ".dyn.v1.Item" client_streaming: true
    options { [google.api.http] { post: "/v1/items:collect" body: "*" } }
  }
  method { name: "Chat" input_type: ".dyn.v1.Item" output_type: ".dyn.v1.Item" client_streaming: true server_streaming: true }
  method { name: "Plain" input_type: ".dyn.v1.Item" output_type: ".dyn.v1.Item" }
}
`

// transOption appends a trans.v1 binding option, which rest does not link,
// to the options of a method: fields 1, 2 and 3 are strings.
func transOption(opts *descriptorpb.MethodOptions, number protowire.Number, fields ...string) {
	var msg []byte
	for i, f := range fields {
		if f != "" {
			msg = protowire.AppendString(protowire.AppendTag(msg, protowire.Number(i+1), protowire.BytesType), f)
		}
	}
	raw := protowire.AppendBytes(protowire.AppendTag(nil, number, protowire.BytesType), msg)
	opts.ProtoReflect().SetUnknown(append(opts.ProtoReflect().GetUnknown(), raw...))
}

// itemsProto parses itemsFile and lets edit change it before it is built.
func itemsProto(t testing.TB, edit func(*descriptorpb.FileDescriptorProto)) protoreflect.FileDescriptor {
	t.Helper()
	fdp := new(descriptorpb.FileDescriptorProto)
	if err := prototext.Unmarshal([]byte(itemsFile), fdp); err != nil {
		t.Fatal(err)
	}
	methods := fdp.GetService()[0].GetMethod()
	methods[1].Options = proto.CloneOf(methods[1].GetOptions())
	transOption(methods[1].Options, sseOption, "/v1/items/{id}:events", "id", "")
	methods[3].Options = new(descriptorpb.MethodOptions)
	transOption(methods[3].Options, webSocketOption, "/v1/items:chat")
	if edit != nil {
		edit(fdp)
	}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	return fd
}

// itemsBackend serves dyn.v1.Items with dynamic messages on a loopback
// gRPC server, with reflection, and returns a connection to it.
func itemsBackend(t testing.TB, fd protoreflect.FileDescriptor) *grpc.ClientConn {
	t.Helper()
	item := fd.Messages().ByName("Item")
	fields := item.Fields()
	id, count, tags := fields.ByName("id"), fields.ByName("count"), fields.ByName("tags")
	newItem := func() *dynamicpb.Message { return dynamicpb.NewMessage(item) }
	// get answers the request with count incremented and the caller's
	// authorization in tags; id "missing" is NotFound.
	get := func(ctx context.Context, in *dynamicpb.Message) (*dynamicpb.Message, error) {
		switch in.Get(id).String() {
		case "missing":
			return nil, status.Error(codes.NotFound, "no such item")
		case "detailed": // A status that a Luminyra endpoint made public, with details.
			_ = grpc.SetTrailer(ctx, metadata.Pairs(publicStatusKey, "1"))
			st, _ := status.New(codes.InvalidArgument, "bad 100% item").WithDetails(&errdetails.BadRequest{
				FieldViolations: []*errdetails.BadRequest_FieldViolation{{Field: "id", Description: "is detailed"}},
			})
			return nil, st.Err()
		}
		md, _ := metadata.FromIncomingContext(ctx)
		for _, v := range md.Get("authorization") {
			in.Mutable(tags).List().Append(protoreflect.ValueOfString(v))
		}
		_ = grpc.SetHeader(ctx, metadata.Pairs("etag", "v1"))
		_ = grpc.SetTrailer(ctx, metadata.Pairs("x-served", "1"))
		in.Set(count, protoreflect.ValueOfInt64(in.Get(count).Int()+1))
		return in, nil
	}
	desc := grpc.ServiceDesc{
		ServiceName: "dyn.v1.Items",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{MethodName: "Get", Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				in := newItem()
				if err := dec(in); err != nil {
					return nil, err
				}
				return get(ctx, in)
			}},
			{MethodName: "Plain", Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				in := newItem()
				if err := dec(in); err != nil {
					return nil, err
				}
				return get(ctx, in)
			}},
		},
		Streams: []grpc.StreamDesc{
			// Watch sends count copies of the request, then fails if the id is "fail".
			{StreamName: "Watch", ServerStreams: true, Handler: func(_ any, s grpc.ServerStream) error {
				in := newItem()
				if err := s.RecvMsg(in); err != nil {
					return err
				}
				if in.Get(id).String() == "missing" {
					return status.Error(codes.NotFound, "no such item")
				}
				for range in.Get(count).Int() {
					if err := s.SendMsg(in); err != nil {
						return err
					}
				}
				if in.Get(id).String() == "fail" {
					return status.Error(codes.Aborted, "stream failed")
				}
				return nil
			}},
			// Collect joins the ids it receives.
			{StreamName: "Collect", ClientStreams: true, Handler: func(_ any, s grpc.ServerStream) error {
				var ids []string
				for {
					in := newItem()
					err := s.RecvMsg(in)
					if errors.Is(err, io.EOF) {
						break
					}
					if err != nil {
						return err
					}
					ids = append(ids, in.Get(id).String())
				}
				out := newItem()
				out.Set(id, protoreflect.ValueOfString(strings.Join(ids, ",")))
				return s.SendMsg(out)
			}},
			// Chat echoes every message.
			{StreamName: "Chat", ClientStreams: true, ServerStreams: true, Handler: func(_ any, s grpc.ServerStream) error {
				for {
					in := newItem()
					if err := s.RecvMsg(in); err != nil {
						if errors.Is(err, io.EOF) {
							return nil
						}
						return err
					}
					if err := s.SendMsg(in); err != nil {
						return err
					}
				}
			}},
		},
	}
	server := grpc.NewServer()
	server.RegisterService(&desc, struct{}{})
	files := new(protoregistry.Files)
	if err := registerFile(files, fd); err != nil {
		t.Fatal(err)
	}
	reflectionpb.RegisterServerReflectionServer(server, reflection.NewServerV1(reflection.ServerOptions{
		Services: server, DescriptorResolver: files, ExtensionResolver: protoregistry.GlobalTypes,
	}))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve(ln)
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

// itemsGateway returns a gateway with dyn.v1.Items installed by Replace.
func itemsGateway(t testing.TB, opts Options) (*Gateway, *grpc.ClientConn) {
	t.Helper()
	fd := itemsProto(t, nil)
	conn := itemsBackend(t, fd)
	s, err := DynamicService(fd.Services().ByName("Items"), conn)
	if err != nil {
		t.Fatal(err)
	}
	if opts.SSE == nil {
		opts.SSE = &sse.Server{InitialResponseDelay: -1, HeartbeatInterval: -1}
	}
	if opts.WebSocket == nil {
		opts.WebSocket = socketHandler(func(http.ResponseWriter, *http.Request, func(context.Context) (WebSocketStream, error)) {})
	}
	g := New(nil, opts)
	if err := g.Replace(s); err != nil {
		t.Fatal(err)
	}
	return g, conn
}

func TestDynamicUnary(t *testing.T) {
	g, _ := itemsGateway(t, Options{ResponseHeaders: []string{"etag"}, AllowCrossOrigin: true})
	note := `{"@type":"type.googleapis.com/dyn.v1.Note","text":"hi"}`
	for _, tc := range []struct {
		name, method, path, body, want string
		code                           int
	}{
		{"path and query", "GET", "/v1/items/a?count=2&tags=x", "",
			`{"id":"a","count":"3","tags":["x","Bearer t"],"extra":null,"child":null}`, 200},
		{"body", "POST", "/v1/items", `{"id":"b","extra":` + note + `}`,
			`{"id":"b","count":"1","tags":["Bearer t"],"extra":` + note + `,"child":null}`, 200},
		{"response body", "GET", "/v1/items/c/child?child.id=d", "",
			`{"id":"d","count":"0","tags":[],"extra":null,"child":null}`, 200},
		{"backend error", "GET", "/v1/items/missing", "", "", 404},
		{"public error", "GET", "/v1/items/detailed", "", "", 400},
		{"bad query", "GET", "/v1/items/a?count=x", "", "", 400},
		{"unknown route", "GET", "/v1/nothing", "", "", 404},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			r.Header.Set("Authorization", "Bearer t")
			if tc.body != "" {
				r.Header.Set("Content-Type", "application/json")
			}
			w := serve(g, r)
			if w.Code != tc.code {
				t.Fatalf("status %d, want %d: %s", w.Code, tc.code, w.Body)
			}
			var compact bytes.Buffer // protojson varies its spacing
			_ = json.Compact(&compact, w.Body.Bytes())
			if tc.want != "" && compact.String() != tc.want {
				t.Errorf("body %s\nwant %s", w.Body, tc.want)
			}
			if tc.code == 200 && w.Header().Get("Etag") != "v1" {
				t.Errorf("etag = %q", w.Header().Get("Etag"))
			}
		})
	}
}

func TestDynamicLimitsAndTimeout(t *testing.T) {
	g, _ := itemsGateway(t, Options{MaxRequestBytes: 16, UnaryTimeout: 1})
	r := httptest.NewRequest("POST", "/v1/items", strings.NewReader(`{"id":"a much longer identifier"}`))
	r.Header.Set("Content-Type", "application/json")
	if w := serve(g, r); w.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("large body: %d", w.Code)
	}
	if w := serve(g, httptest.NewRequest("GET", "/v1/items/a", nil)); w.Code != http.StatusGatewayTimeout {
		t.Errorf("timeout: %d %s", w.Code, w.Body)
	}
}

func TestDynamicServerStream(t *testing.T) {
	g, _ := itemsGateway(t, Options{})
	w := serve(g, httptest.NewRequest("GET", "/v1/items/fail:watch?count=2", nil))
	lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/x-ndjson" || len(lines) != 3 ||
		!strings.HasPrefix(lines[0], `{"result":{"id":"fail",`) || !strings.Contains(lines[0], `"count":"2"`) || !strings.HasPrefix(lines[2], `{"error":`) {
		t.Fatalf("%d %v %q", w.Code, w.Header(), lines)
	}
	if w := serve(g, httptest.NewRequest("GET", "/v1/items/missing:watch", nil)); w.Code != 404 {
		t.Errorf("early error: %d", w.Code)
	}
}

func TestDynamicSSE(t *testing.T) {
	g, _ := itemsGateway(t, Options{})
	server := httptest.NewServer(g)
	defer server.Close()
	resp, err := http.Get(server.URL + "/v1/items/e:events?count=2")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var events []string
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		if line := scanner.Text(); strings.HasPrefix(line, "id:") || strings.HasPrefix(line, "data:") {
			events = append(events, line)
		}
	}
	if len(events) != 4 || events[0] != "id: e" || !strings.HasPrefix(events[1], `data: {"id":"e",`) || !strings.Contains(events[1], `"count":"2"`) {
		t.Fatalf("events %q", events)
	}
}

func TestDynamicClientStream(t *testing.T) {
	g, _ := itemsGateway(t, Options{})
	r := httptest.NewRequest("POST", "/v1/items:collect", strings.NewReader("{\"id\":\"a\"}\n{\"id\":\"b\"}\n"))
	r.Header.Set("Content-Type", "application/x-ndjson")
	if w := serve(g, r); w.Code != 200 || !strings.HasPrefix(w.Body.String(), `{"id":"a,b"`) {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
}

func TestDynamicWebSocket(t *testing.T) {
	var got []byte
	handler := socketHandler(func(_ http.ResponseWriter, r *http.Request, open func(context.Context) (WebSocketStream, error)) {
		stream, err := open(r.Context())
		if err != nil {
			t.Error(err)
			return
		}
		if err := stream.Send([]byte(`{"id":"w"}`)); err != nil {
			t.Error(err)
		}
		_ = stream.CloseSend()
		if got, err = stream.Recv(); err != nil {
			t.Error(err)
		}
	})
	g, _ := itemsGateway(t, Options{WebSocket: handler})
	serve(g, httptest.NewRequest("GET", "/v1/items:chat", nil))
	if !strings.HasPrefix(string(got), `{"id":"w"`) {
		t.Fatalf("echo %s", got)
	}
}

func TestDynamicServices(t *testing.T) {
	fd := itemsProto(t, nil)
	conn := itemsBackend(t, fd)
	files := new(protoregistry.Files)
	if err := registerFile(files, fd); err != nil {
		t.Fatal(err)
	}
	all, err := DynamicServices(files, conn)
	if err != nil || len(all) != 1 || all[0].Name != "dyn.v1.Items" || len(all[0].Bindings) != 7 {
		t.Fatalf("all services: %v, %v", all, err)
	}
	if _, err := DynamicServices(files, conn, "dyn.v1.Items"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"dyn.v1.Missing", "dyn.v1.Item"} {
		if _, err := DynamicServices(files, conn, name); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	if _, err := DynamicServices(nil, conn); err == nil {
		t.Error("nil files were accepted")
	}

	// The descriptors fetched with reflection build the same service.
	reflected, err := ReflectFiles(t.Context(), conn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reflected.FindDescriptorByName("grpc.reflection.v1.ServerReflection"); err == nil {
		t.Error("reflection fetched the reflection service")
	}
	services, err := DynamicServices(reflected, conn, "dyn.v1.Items")
	if err != nil || len(services[0].Bindings) != 7 {
		t.Fatalf("reflected services: %v, %v", services, err)
	}
	g := New(nil, Options{SSE: &sse.Server{}, WebSocket: socketHandler(nil)})
	if err := g.Replace(services...); err != nil {
		t.Fatal(err)
	}
	if w := serve(g, httptest.NewRequest("GET", "/v1/items/r", nil)); w.Code != 200 {
		t.Errorf("reflected binding: %d %s", w.Code, w.Body)
	}
	if _, err := ReflectFiles(t.Context(), conn, "dyn.v1.Missing"); err == nil {
		t.Error("reflection found a missing service")
	}
}

func TestDynamicServiceErrors(t *testing.T) {
	conn := new(grpc.ClientConn) // never called
	method := func(i int) func(*descriptorpb.FileDescriptorProto) *descriptorpb.MethodDescriptorProto {
		return func(f *descriptorpb.FileDescriptorProto) *descriptorpb.MethodDescriptorProto {
			return f.Service[0].Method[i]
		}
	}
	get, watch, chat, plain := method(0), method(1), method(3), method(4)
	httpRule := func(m *descriptorpb.MethodDescriptorProto, text string) {
		m.Options = new(descriptorpb.MethodOptions)
		if err := prototext.Unmarshal([]byte(`[google.api.http] {`+text+`}`), m.Options); err != nil {
			panic(err)
		}
	}
	for name, edit := range map[string]func(*descriptorpb.FileDescriptorProto){
		"bidirectional HTTP": func(f *descriptorpb.FileDescriptorProto) { httpRule(chat(f), `post: "/chat" body: "*"`) },
		"nested additional": func(f *descriptorpb.FileDescriptorProto) {
			httpRule(get(f), `get: "/a" additional_bindings { get: "/b" additional_bindings { get: "/c" } }`)
		},
		"custom star":         func(f *descriptorpb.FileDescriptorProto) { httpRule(get(f), `custom { kind: "*" path: "/a" }`) },
		"custom invalid":      func(f *descriptorpb.FileDescriptorProto) { httpRule(get(f), `custom { kind: "A B" path: "/a" }`) },
		"custom lowercase":    func(f *descriptorpb.FileDescriptorProto) { httpRule(get(f), `custom { kind: "purge" path: "/a" }`) },
		"no pattern":          func(f *descriptorpb.FileDescriptorProto) { httpRule(get(f), `body: "*"`) },
		"unknown field":       func(f *descriptorpb.FileDescriptorProto) { httpRule(get(f), `get: "/v1/{nope}"`) },
		"client stream body":  func(f *descriptorpb.FileDescriptorProto) { httpRule(method(2)(f), `post: "/collect"`) },
		"SSE on unary":        func(f *descriptorpb.FileDescriptorProto) { transOption(plain(f).Options, sseOption, "/a") },
		"WebSocket on unary":  func(f *descriptorpb.FileDescriptorProto) { transOption(plain(f).Options, webSocketOption, "/a") },
		"SSE and WebSocket":   func(f *descriptorpb.FileDescriptorProto) { transOption(watch(f).Options, webSocketOption, "/a") },
		"SSE id field":        func(f *descriptorpb.FileDescriptorProto) { transOption(watch(f).Options, sseOption, "", "count") },
		"SSE resume field":    func(f *descriptorpb.FileDescriptorProto) { transOption(watch(f).Options, sseOption, "", "", "tags") },
		"WebSocket variable":  func(f *descriptorpb.FileDescriptorProto) { transOption(chat(f).Options, webSocketOption, "/a/{id}") },
		"WebSocket wildcard":  func(f *descriptorpb.FileDescriptorProto) { transOption(chat(f).Options, webSocketOption, "/a/*") },
		"malformed SSE":       func(f *descriptorpb.FileDescriptorProto) { malformedOption(watch(f).Options, sseOption) },
		"malformed WebSocket": func(f *descriptorpb.FileDescriptorProto) { malformedOption(chat(f).Options, webSocketOption) },
		"malformed HTTP":      func(f *descriptorpb.FileDescriptorProto) { malformedOption(get(f).Options, httpOption) },
	} {
		t.Run(name, func(t *testing.T) {
			fd := itemsProto(t, func(f *descriptorpb.FileDescriptorProto) {
				for _, m := range f.Service[0].Method {
					if m.Options == nil {
						m.Options = new(descriptorpb.MethodOptions)
					}
				}
				edit(f)
			})
			if _, err := DynamicService(fd.Services().Get(0), conn); err == nil {
				t.Fatal("accepted")
			}
		})
	}
	sd := itemsProto(t, nil).Services().Get(0)
	if _, err := DynamicService(sd, nil); err == nil {
		t.Error("a nil connection was accepted")
	}
	if _, err := DynamicService(sd, (*grpc.ClientConn)(nil)); err == nil {
		t.Error("a nil *grpc.ClientConn was accepted")
	}
	if _, err := DynamicService(sd, New(nil, Options{}).Conn()); err == nil {
		t.Error("the in-process connection was accepted")
	}
	if _, err := DynamicService(nil, conn); err == nil {
		t.Error("a nil descriptor was accepted")
	}
}

// malformedOption appends a binding option whose message is truncated.
func malformedOption(opts *descriptorpb.MethodOptions, number protowire.Number) {
	raw := protowire.AppendBytes(protowire.AppendTag(nil, number, protowire.BytesType), []byte{0x0a, 0x05, 'a'})
	opts.ProtoReflect().SetUnknown(append(opts.ProtoReflect().GetUnknown(), raw...))
}

func TestReadStrings(t *testing.T) {
	var a, b string
	raw := protowire.AppendVarint(protowire.AppendTag(nil, 3, protowire.VarintType), 7) // ignored
	raw = protowire.AppendString(protowire.AppendTag(raw, 2, protowire.BytesType), "two")
	raw = protowire.AppendString(protowire.AppendTag(raw, 9, protowire.BytesType), "ignored")
	if err := readStrings(raw, &a, &b); err != nil || a != "" || b != "two" {
		t.Fatalf("%q %q %v", a, b, err)
	}
	for _, bad := range [][]byte{{0x80}, {0x0a, 0x05}, {0x18, 0x80}} {
		if err := readStrings(bad, &a); err == nil {
			t.Errorf("%x was accepted", bad)
		}
	}
}

// Replace, ReplaceAll and Remove swap routes atomically while requests are
// served.
func TestReplaceRoutes(t *testing.T) {
	g := New(nil, Options{})
	route := func(path string) Binding {
		return newBinding("GET", path, noAdapter, func(_ *Gateway, w http.ResponseWriter, _ *http.Request, _ map[string]string) {
			_, _ = w.Write([]byte(path))
		})
	}
	code := func(path string) int { return serve(g, httptest.NewRequest("GET", path, nil)).Code }
	if err := g.Register(Service{Name: "fixed", Install: func(grpc.ServiceRegistrar) {}, Bindings: []Binding{route("/fixed")}}); err != nil {
		t.Fatal(err)
	}
	if err := g.Replace(Service{Name: "a", Bindings: []Binding{route("/a")}}, Service{Name: "b", Bindings: []Binding{route("/b")}}); err != nil {
		t.Fatal(err)
	}
	if code("/a") != 200 || code("/b") != 200 || code("/fixed") != 200 {
		t.Fatal("routes missing after Replace")
	}
	// Replacing a moves its route; b and the registered service stay.
	if err := g.Replace(Service{Name: "a", Bindings: []Binding{route("/a2")}}); err != nil {
		t.Fatal(err)
	}
	if code("/a") != 404 || code("/a2") != 200 || code("/b") != 200 {
		t.Fatal("Replace did not move the route")
	}
	// A route moves from b to c in one ReplaceAll, which also drops a.
	if err := g.ReplaceAll(Service{Name: "c", Bindings: []Binding{route("/b")}}); err != nil {
		t.Fatal(err)
	}
	if code("/a2") != 404 || code("/b") != 200 || code("/fixed") != 200 {
		t.Fatal("ReplaceAll kept a dropped route")
	}
	if err := g.Remove("c", "unknown"); err != nil || code("/b") != 404 || code("/fixed") != 200 {
		t.Fatalf("Remove: %v", err)
	}
	if err := g.Remove(); err != nil {
		t.Fatal(err)
	}

	for name, err := range map[string]error{
		"Remove registered":    g.Remove("fixed"),
		"Replace registered":   g.Replace(Service{Name: "fixed"}),
		"Replace with install": g.Replace(Service{Name: "x", Install: func(grpc.ServiceRegistrar) {}}),
		"Replace unnamed":      g.Replace(Service{}),
		"Replace twice":        g.Replace(Service{Name: "x"}, Service{Name: "x"}),
		"Replace conflict":     g.Replace(Service{Name: "x", Bindings: []Binding{route("/fixed")}}),
		"Replace bad binding":  g.Replace(Service{Name: "x", Bindings: []Binding{route("bad")}}),
		"Replace needs SSE":    g.Replace(Service{Name: "x", Bindings: []Binding{{method: "GET", adapter: sseAdapter}}}),
	} {
		if err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	if code("/fixed") != 200 {
		t.Fatal("a rejected change altered the routes")
	}
	// A replaceable service cannot be registered under its name.
	if err := g.Replace(Service{Name: "d"}); err != nil {
		t.Fatal(err)
	}
	if err := g.Register(Service{Name: "d", Install: func(grpc.ServiceRegistrar) {}}); err == nil {
		t.Error("Register reused a replaceable name")
	}
	var nilGateway *Gateway
	if nilGateway.Replace() == nil || nilGateway.Remove() == nil {
		t.Error("a nil gateway accepted changes")
	}
	if New(nil, Options{ForwardHeaders: []string{"Host"}}).Replace() == nil {
		t.Error("an invalid option was not reported")
	}
	server := grpc.NewServer()
	server.RegisterService(&serverEchoDesc, struct{}{})
	if New(server, Options{}).Replace(Service{Name: "test.Echo"}) == nil {
		t.Error("Replace took a native service's name")
	}

	// Requests keep being served, by one table or the other, during swaps.
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				if c := code("/fixed"); c != 200 {
					t.Errorf("fixed route answered %d during a swap", c)
					return
				}
				code("/swap")
			}
		})
	}
	for i := range 200 {
		err := g.ReplaceAll(Service{Name: fmt.Sprint("s", i%3), Bindings: []Binding{route("/swap")}})
		if err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
}

// Every google.api.http pattern kind becomes a route.
func TestDynamicPatterns(t *testing.T) {
	fd := itemsProto(t, func(f *descriptorpb.FileDescriptorProto) {
		f.Service[0].Method[0].Options = new(descriptorpb.MethodOptions)
		if err := prototext.Unmarshal([]byte(`[google.api.http] {
			put: "/v1/items/{id}" body: "*"
			additional_bindings { delete: "/v1/items/{id}" }
			additional_bindings { patch: "/v1/items/{id}" body: "child" }
			additional_bindings { custom { kind: "PURGE" path: "/v1/items/{id}" } }
		}`), f.Service[0].Method[0].Options); err != nil {
			t.Fatal(err)
		}
	})
	g := New(nil, Options{SSE: &sse.Server{}, WebSocket: socketHandler(nil), AllowCrossOrigin: true})
	s, err := DynamicService(fd.Services().Get(0), itemsBackend(t, fd))
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Replace(s); err != nil {
		t.Fatal(err)
	}
	for _, method := range []string{"PUT", "DELETE", "PATCH", "PURGE"} {
		r := httptest.NewRequest(method, "/v1/items/a", strings.NewReader("{}"))
		r.Header.Set("Content-Type", "application/json")
		if w := serve(g, r); w.Code != 200 {
			t.Errorf("%s: %d %s", method, w.Code, w.Body)
		}
	}
}

func TestDynamicTypes(t *testing.T) {
	fd := itemsProto(t, nil)
	files := new(protoregistry.Files)
	if err := registerFile(files, fd); err != nil {
		t.Fatal(err)
	}
	if err := registerFile(files, fd); err != nil {
		t.Fatalf("registering a file twice: %v", err)
	}
	types := newTypes(files)
	if mt, err := types.FindMessageByName("dyn.v1.Note"); err != nil || mt.Descriptor().FullName() != "dyn.v1.Note" {
		t.Errorf("file type: %v", err)
	}
	if _, err := types.FindMessageByName("google.protobuf.Duration"); err != nil {
		t.Errorf("linked type: %v", err)
	}
	if _, err := types.FindMessageByURL("type.googleapis.com/google.protobuf.Duration"); err != nil {
		t.Errorf("linked type by URL: %v", err)
	}
	if _, err := types.FindExtensionByName("google.api.http"); err != nil {
		t.Errorf("extension: %v", err)
	}
	if _, err := types.FindExtensionByNumber("google.protobuf.MethodOptions", 72295728); err != nil {
		t.Errorf("extension by number: %v", err)
	}
	// An extension declared in the service's files resolves from them.
	ext := &descriptorpb.FileDescriptorProto{
		Name: new("dyn/v1/ext.proto"), Package: new("dyn.v1"), Syntax: new("proto2"),
		Dependency: []string{"google/protobuf/descriptor.proto"},
		Extension: []*descriptorpb.FieldDescriptorProto{{
			Name: new("tag"), Number: new(int32(50000)), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(),
			Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Extendee: new(".google.protobuf.MethodOptions"),
		}},
	}
	extFile, err := protodesc.NewFile(ext, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	if err := registerFile(files, extFile); err != nil {
		t.Fatal(err)
	}
	types = newTypes(files)
	if _, err := types.FindExtensionByName("dyn.v1.tag"); err != nil {
		t.Errorf("file extension: %v", err)
	}
	if _, err := types.FindExtensionByNumber("google.protobuf.MethodOptions", 50000); err != nil {
		t.Errorf("file extension by number: %v", err)
	}
	// A file that conflicts with one already registered is reported.
	clash := proto.CloneOf(ext)
	clash.Name = new("dyn/v1/clash.proto")
	clashFile, err := protodesc.NewFile(clash, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	if err := registerFile(files, clashFile); err == nil {
		t.Error("a conflicting file was registered")
	}
}
