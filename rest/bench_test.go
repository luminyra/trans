package rest

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/trans/rest/internal/fieldpath"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/sse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Run with: GOWORK=off go test -run '^$' -bench . -benchmem

type discardWriter struct{ h http.Header }

func (w *discardWriter) Header() http.Header         { return w.h }
func (w *discardWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *discardWriter) WriteHeader(int)             {}

var benchFile = &descriptorpb.FileDescriptorProto{
	Name: new("orders/v1/orders.proto"), Package: new("orders.v1"),
	Dependency: []string{"google/api/annotations.proto", "google/protobuf/timestamp.proto"},
	Options:    &descriptorpb.FileOptions{JavaPackage: new("com.example.orders"), GoPackage: new("example.com/orders")},
}

func benchCall(context.Context, *descriptorpb.FileDescriptorProto, ...grpc.CallOption) (*descriptorpb.FileDescriptorProto, error) {
	return benchFile, nil
}

// benchGateway registers n unrelated routes in front of the measured ones.
func benchGateway(b *testing.B, n int) *Gateway {
	server := grpc.NewServer()
	b.Cleanup(server.Stop)
	g := New(server, Options{Conn: new(grpc.ClientConn)})
	bindings := make([]Binding, 0, n+2)
	for i := range n {
		bindings = append(bindings, Unary(fmt.Sprintf("GET /v1/res%d/{name}/items/{package}", i), benchCall))
	}
	bindings = append(bindings,
		Unary("GET /v1/files/{name}", benchCall),
		Unary("POST /v1/files/{name}", benchCall, Body("*")))
	if err := g.Register(Service{Name: "bench.S", Install: func(grpc.ServiceRegistrar) {}, Bindings: bindings}); err != nil {
		b.Fatal(err)
	}
	return g
}

func serveLoop(b *testing.B, h http.Handler, r *http.Request) {
	w := &discardWriter{h: http.Header{}}
	b.ReportAllocs()
	for b.Loop() {
		clear(w.h)
		h.ServeHTTP(w, r)
	}
}

func BenchmarkRouteNotFound(b *testing.B) {
	for _, n := range []int{10, 100, 500} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			serveLoop(b, benchGateway(b, n), httptest.NewRequest("GET", "/v1/missing/x", nil))
		})
	}
}

func BenchmarkUnaryGET(b *testing.B) {
	for _, n := range []int{0, 500} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			r := httptest.NewRequest("GET", "/v1/files/orders.proto?package=orders.v1&dependency=a&dependency=b&options.javaPackage=com.x&unknown=1", nil)
			serveLoop(b, benchGateway(b, n), r)
		})
	}
}

func BenchmarkUnaryPOST(b *testing.B) {
	g := benchGateway(b, 0)
	body, _ := protojson.Marshal(benchFile)
	w := &discardWriter{h: http.Header{}}
	b.ReportAllocs()
	for b.Loop() {
		clear(w.h)
		g.ServeHTTP(w, httptest.NewRequest("POST", "/v1/files/orders.proto", strings.NewReader(string(body))))
	}
}

func BenchmarkBindQuery(b *testing.B) {
	r := httptest.NewRequest("GET", "/?package=orders.v1&dependency=a&dependency=b&options.javaPackage=com.x&publicDependency=3&unknown=1", nil)
	params := map[string]string{"name": "orders.proto"}
	rule, err := compileRule(benchFile.ProtoReflect().Descriptor(), "", "", []string{"name"})
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		_ = bindRequest(new(descriptorpb.FileDescriptorProto), r, params, rule)
	}
}

func BenchmarkParseInt(b *testing.B) {
	f := benchFile.ProtoReflect().Descriptor().Fields().ByName("public_dependency")
	b.ReportAllocs()
	for b.Loop() {
		_, _ = parseFieldValue(f, "12345", protoreflect.Value{})
	}
}

func BenchmarkResponseBodyField(b *testing.B) {
	fields := fieldpath.Lookup(benchFile.ProtoReflect().Descriptor(), "options.java_package")
	b.ReportAllocs()
	for b.Loop() {
		_, _ = marshalResponse(benchFile, fields, nil)
	}
}

// tickDesc is a server-streaming service that sends value copies of one
// message, in the shape protoc-gen-go-grpc generates.
var tickDesc = grpc.ServiceDesc{
	ServiceName: "bench.Ticks",
	HandlerType: (*any)(nil),
	Streams: []grpc.StreamDesc{{StreamName: "Watch", ServerStreams: true, Handler: func(_ any, s grpc.ServerStream) error {
		in := new(wrapperspb.Int64Value)
		if err := s.RecvMsg(in); err != nil {
			return err
		}
		msg := wrapperspb.String("hello world event payload")
		for range in.Value {
			if err := s.SendMsg(msg); err != nil {
				return err
			}
		}
		return nil
	}}},
}

// tickGateway registers bench.Ticks in-process with an SSE binding.
func tickGateway(b *testing.B) *Gateway {
	server := grpc.NewServer()
	b.Cleanup(server.Stop)
	gw := New(server, Options{SSE: &sse.Server{InitialResponseDelay: -1, HeartbeatInterval: -1}})
	err := gw.Register(Service{
		Name:     "bench.Ticks",
		Install:  func(s grpc.ServiceRegistrar) { s.RegisterService(&tickDesc, struct{}{}) },
		Bindings: []Binding{SSE("GET /ticks", watchTicks(gw), nil)},
	})
	if err != nil {
		b.Fatal(err)
	}
	return gw
}

func watchTicks(gw *Gateway) func(context.Context, *wrapperspb.Int64Value, ...grpc.CallOption) (grpc.ServerStreamingClient[wrapperspb.StringValue], error) {
	return func(ctx context.Context, in *wrapperspb.Int64Value, opts ...grpc.CallOption) (grpc.ServerStreamingClient[wrapperspb.StringValue], error) {
		s, err := gw.Conn().NewStream(ctx, &tickDesc.Streams[0], "/bench.Ticks/Watch", opts...)
		if err != nil {
			return nil, err
		}
		if err := s.SendMsg(in); err != nil {
			return nil, err
		}
		if err := s.CloseSend(); err != nil {
			return nil, err
		}
		return &grpc.GenericClientStream[wrapperspb.Int64Value, wrapperspb.StringValue]{ClientStream: s}, nil
	}
}

// streamWriter discards the response and supports flushing and deadlines,
// as an HTTP/1 connection does.
type streamWriter struct{ discardWriter }

func (*streamWriter) Flush()                           {}
func (*streamWriter) SetWriteDeadline(time.Time) error { return nil }

// BenchmarkLocalStream measures one message on an in-process server stream.
func BenchmarkLocalStream(b *testing.B) {
	gw := tickGateway(b)
	b.ReportAllocs()
	stream, err := watchTicks(gw)(b.Context(), wrapperspb.Int64(int64(b.N)))
	if err != nil {
		b.Fatal(err)
	}
	for {
		if _, err := stream.Recv(); err != nil {
			if !errors.Is(err, io.EOF) {
				b.Fatal(err)
			}
			return
		}
	}
}

// BenchmarkSSEGateway measures one event of an SSE binding: the in-process
// stream, ProtoJSON and the event frame.
func BenchmarkSSEGateway(b *testing.B) {
	gw := tickGateway(b)
	w := &streamWriter{discardWriter{h: http.Header{}}}
	r := httptest.NewRequest("GET", "/ticks?value="+strconv.Itoa(b.N), nil)
	b.ReportAllocs()
	b.ResetTimer()
	gw.ServeHTTP(w, r)
}

// BenchmarkHealthCheck compares a browser call through a loopback gRPC
// connection with the same call dispatched in-process.
func BenchmarkHealthCheck(b *testing.B) {
	hs := health.NewServer()
	install := func(s grpc.ServiceRegistrar) { healthpb.RegisterHealthServer(s, hs) }

	lis := rpc.NewEndpoint("127.0.0.1:0", rpc.Options{})
	if err := lis.Start(b.Context()); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = lis.Close() })
	lis.SetReady(true) // The endpoint serves its own health service.
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = conn.Close() })

	for _, tc := range []struct {
		name string
		conn *grpc.ClientConn
	}{{"loopback", conn}, {"in-process", nil}} {
		server := grpc.NewServer()
		b.Cleanup(server.Stop)
		gw := New(server, Options{Conn: tc.conn})
		client := healthpb.NewHealthClient(gw.Conn())
		err := gw.Register(Service{Name: "grpc.health.v1.Health", Install: install, Bindings: []Binding{
			Unary("GET /health", client.Check),
		}})
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name, func(b *testing.B) { serveLoop(b, gw, httptest.NewRequest("GET", "/health", nil)) })
		b.Run(tc.name+"-parallel", func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				r, w := httptest.NewRequest("GET", "/health", nil), &discardWriter{h: http.Header{}}
				for pb.Next() {
					clear(w.h)
					gw.ServeHTTP(w, r)
				}
			})
		})
	}
}

// wireConn answers every unary call with response, encoding the request
// and decoding the response as a network connection would, so that typed
// and dynamic messages pay their own codec costs.
type wireConn struct {
	grpc.ClientConnInterface
	response []byte
}

func (c wireConn) Invoke(_ context.Context, _ string, args, reply any, _ ...grpc.CallOption) error {
	if _, err := proto.Marshal(args.(proto.Message)); err != nil {
		return err
	}
	return proto.Unmarshal(c.response, reply.(proto.Message))
}

// filesService declares bench.Files with the same routes as benchGateway,
// for a dynamic gateway built from descriptors.
const filesService = `
name: "bench/files.proto"
package: "bench"
dependency: ["google/api/annotations.proto", "google/protobuf/descriptor.proto"]
syntax: "proto3"
service {
  name: "Files"
  method {
    name: "Get" input_type: ".google.protobuf.FileDescriptorProto" output_type: ".google.protobuf.FileDescriptorProto"
    options { [google.api.http] { get: "/v1/files/{name}" additional_bindings { post: "/v1/files/{name}" body: "*" } } }
  }
}
`

// typedAndDynamic returns gateways that serve the same routes through the
// same stub connection, from generated types and from descriptors.
func typedAndDynamic(b *testing.B) (typed, dynamic *Gateway) {
	response, _ := proto.Marshal(benchFile)
	conn := wireConn{response: response}
	call := func(ctx context.Context, in *descriptorpb.FileDescriptorProto, opts ...grpc.CallOption) (*descriptorpb.FileDescriptorProto, error) {
		out := new(descriptorpb.FileDescriptorProto)
		return out, conn.Invoke(ctx, "/bench.Files/Get", in, out, append([]grpc.CallOption{grpc.StaticMethod()}, opts...)...)
	}
	typed = New(nil, Options{Conn: conn})
	err := typed.Register(Service{Name: "bench.Files", Bindings: []Binding{
		Unary("GET /v1/files/{name}", call),
		Unary("POST /v1/files/{name}", call, Body("*")),
	}})
	if err != nil {
		b.Fatal(err)
	}
	fdp := new(descriptorpb.FileDescriptorProto)
	if err := prototext.Unmarshal([]byte(filesService), fdp); err != nil {
		b.Fatal(err)
	}
	fd, err := protodesc.NewFile(fdp, protoregistry.GlobalFiles)
	if err != nil {
		b.Fatal(err)
	}
	s, err := DynamicService(fd.Services().Get(0), conn)
	if err != nil {
		b.Fatal(err)
	}
	dynamic = New(nil, Options{Conn: conn})
	if err := dynamic.Replace(s); err != nil {
		b.Fatal(err)
	}
	return typed, dynamic
}

// BenchmarkDynamic compares a binding built from descriptors with the
// typed binding of the same RPC, both over a stub connection that encodes
// the request and decodes the response.
func BenchmarkDynamic(b *testing.B) {
	typed, dynamic := typedAndDynamic(b)
	body, _ := protojson.Marshal(benchFile)
	for _, gw := range []struct {
		name string
		g    *Gateway
	}{{"typed", typed}, {"dynamic", dynamic}} {
		b.Run("GET/"+gw.name, func(b *testing.B) {
			serveLoop(b, gw.g, httptest.NewRequest("GET", "/v1/files/orders.proto?package=orders.v1&dependency=a&dependency=b&options.javaPackage=com.x&unknown=1", nil))
		})
		b.Run("POST/"+gw.name, func(b *testing.B) {
			w := &discardWriter{h: http.Header{}}
			b.ReportAllocs()
			for b.Loop() {
				clear(w.h)
				r := httptest.NewRequest("POST", "/v1/files/orders.proto", strings.NewReader(string(body)))
				r.Header.Set("Content-Type", "application/json")
				gw.g.ServeHTTP(w, r)
			}
		})
	}
}

// webConn answers every stream with one message, without a network.
type webConn struct {
	grpc.ClientConnInterface
	response []byte
}

func (c webConn) NewStream(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
	return &webStream{response: c.response}, nil
}

type webStream struct {
	grpc.ClientStream
	response []byte
	sent     bool
}

func (*webStream) SendMsg(any) error            { return nil }
func (*webStream) CloseSend() error             { return nil }
func (*webStream) Header() (metadata.MD, error) { return nil, nil }
func (*webStream) Trailer() metadata.MD         { return nil }
func (s *webStream) RecvMsg(m any) error {
	if s.sent {
		return io.EOF
	}
	s.sent = true
	*m.(*[]byte) = append((*m.(*[]byte))[:0], s.response...)
	return nil
}

// BenchmarkGRPCWeb measures the gateway's part of a unary gRPC-Web call:
// framing the request and the response, without a network.
func BenchmarkGRPCWeb(b *testing.B) {
	response, _ := proto.Marshal(benchFile)
	g := New(nil, Options{Conn: webConn{response: response}, GRPCWeb: true})
	if err := g.Register(Service{Name: "bench.Files"}); err != nil {
		b.Fatal(err)
	}
	request := frame(0, response)
	for _, contentType := range []string{"application/grpc-web+proto", "application/grpc-web-text"} {
		body := request
		if contentType == grpcWebTextType {
			body = []byte(base64.StdEncoding.EncodeToString(request))
		}
		b.Run(contentType[len("application/"):], func(b *testing.B) {
			w := &streamWriter{discardWriter{h: http.Header{}}}
			r := httptest.NewRequest("POST", "/bench.Files/Get", nil)
			r.Header.Set("Content-Type", contentType)
			reader := bytes.NewReader(body)
			b.ReportAllocs()
			for b.Loop() {
				clear(w.h)
				reader.Reset(body)
				r.Body = io.NopCloser(reader)
				g.ServeHTTP(w, r)
			}
		})
	}
}

// writeCounter counts the writes to the connections of a listener.
type writeCounter struct {
	net.Listener
	writes atomic.Int64
}

func (l *writeCounter) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return countedConn{c, &l.writes}, nil
}

type countedConn struct {
	net.Conn
	writes *atomic.Int64
}

func (c countedConn) Write(p []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(p)
}

// serveCounted serves h on a loopback connection and counts its writes.
func serveCounted(tb testing.TB, h http.Handler) (url string, writes *atomic.Int64) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatal(err)
	}
	counter := &writeCounter{Listener: l}
	server := &http.Server{Handler: h}
	go server.Serve(counter)
	tb.Cleanup(func() { server.Close() })
	return "http://" + l.Addr().String(), &counter.writes
}

// BenchmarkUnaryHTTP includes net/http, which the benchmarks with a
// discardWriter leave out.
func BenchmarkUnaryHTTP(b *testing.B) {
	url, writes := serveCounted(b, benchGateway(b, 0))
	b.ReportAllocs()
	for b.Loop() {
		res, err := http.Get(url + "/v1/files/orders.proto")
		if err != nil {
			b.Fatal(err)
		}
		io.Copy(io.Discard, res.Body)
		res.Body.Close()
	}
	b.ReportMetric(float64(writes.Load())/float64(b.N), "writes/op")
}
