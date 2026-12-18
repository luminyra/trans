package rest

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/trans/rpc/inproc"
	"github.com/luminyra/trans/sse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// echo is a hand-written service in the shape protoc-gen-go-grpc generates.
type echo struct {
	t        *testing.T
	canceled chan struct{}
}

var echoDesc = grpc.ServiceDesc{
	ServiceName: "test.Echo",
	HandlerType: (*any)(nil),
	Methods:     []grpc.MethodDesc{{MethodName: "Unary", Handler: echoUnaryHandler}},
	Streams:     []grpc.StreamDesc{{StreamName: "Bidi", Handler: echoBidiHandler, ServerStreams: true, ClientStreams: true}},
}

func echoUnaryHandler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(wrapperspb.StringValue)
	if err := dec(in); err != nil {
		return nil, err
	}
	handler := func(ctx context.Context, req any) (any, error) {
		return srv.(*echo).unary(ctx, req.(*wrapperspb.StringValue))
	}
	return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/test.Echo/Unary"}, handler)
}

func echoBidiHandler(srv any, stream grpc.ServerStream) error { return srv.(*echo).bidi(stream) }

func (e *echo) unary(ctx context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
	switch in.Value {
	case "fail":
		return nil, status.Error(codes.NotFound, "no such echo")
	case "private":
		return nil, errors.New("db password=hunter2")
	case "nil":
		return nil, nil
	case "panic":
		panic("handler bug")
	case "response headers":
		_ = grpc.SetHeader(ctx, metadata.Pairs("location", "/echo/1", "etag", `"v1"`, "x-private", "secret", "set-cookie", "a=1", "set-cookie", "b=2"))
		_ = grpc.SetHeader(ctx, metadata.Pairs("etag", "bad\nvalue"))
		return in, nil
	case "failing headers":
		_ = grpc.SetHeader(ctx, metadata.Pairs("etag", `"v1"`))
		_ = grpc.SetTrailer(ctx, metadata.Pairs("retry-after", "5", "x-private", "secret"))
		return nil, status.Error(codes.Unavailable, "busy")
	case "ignore deadline":
		time.Sleep(50 * time.Millisecond)
		return in, nil
	case "block":
		<-ctx.Done()
		return nil, ctx.Err()
	case "headers":
		md, _ := metadata.FromIncomingContext(ctx)
		return wrapperspb.String(strings.Join(md.Get("x-tenant"), ",") + "|" + strings.Join(md.Get("authorization"), ",")), nil
	case "context":
		md, _ := metadata.FromIncomingContext(ctx)
		if out, _ := metadata.FromOutgoingContext(ctx); len(out) != 0 {
			e.t.Errorf("handler inherited outgoing metadata %v", out)
		}
		p, _ := peer.FromContext(ctx)
		_, hasDeadline := ctx.Deadline()
		_ = grpc.SetHeader(ctx, metadata.Pairs("h", "1"))
		if method, _ := grpc.Method(ctx); method != "/test.Echo/Unary" {
			e.t.Errorf("method %q", method)
		}
		if err := grpc.SendHeader(ctx, nil); err != nil || grpc.SetHeader(ctx, metadata.Pairs("late", "1")) == nil {
			e.t.Errorf("header accepted after SendHeader: %v", err)
		}
		_ = grpc.SetTrailer(ctx, metadata.Pairs("t", "2"))
		in.Value = "mutated by server" // The caller's request must not change.
		return wrapperspb.String(strings.Join(md.Get("x-tenant"), ",") + "|" + p.Addr.String() + "|" + map[bool]string{true: "deadline"}[hasDeadline]), nil
	}
	return wrapperspb.String(in.Value), nil
}

func (e *echo) bidi(stream grpc.ServerStream) error {
	_ = stream.SetHeader(metadata.Pairs("h", "stream"))
	if method, _ := grpc.Method(stream.Context()); method != "/test.Echo/Bidi" {
		e.t.Errorf("method %q", method)
	}
	if err := stream.SendHeader(nil); err != nil || stream.SetHeader(metadata.Pairs("late", "1")) == nil {
		e.t.Errorf("header accepted after SendHeader: %v", err)
	}
	for {
		in := wrapperspb.String("stale") // RecvMsg replaces the whole message.
		err := stream.RecvMsg(in)
		if errors.Is(err, io.EOF) {
			stream.SetTrailer(metadata.Pairs("t", "stream"))
			return stream.SendMsg(wrapperspb.String("done"))
		}
		if err != nil {
			if e.canceled != nil && status.Code(err) == codes.Canceled {
				close(e.canceled)
			}
			return err
		}
		switch in.Value {
		case "panic":
			panic("stream bug")
		case "fail":
			return status.Error(codes.FailedPrecondition, "stream refused")
		case "wait":
			<-stream.Context().Done()
			close(e.canceled)
			return stream.Context().Err()
		}
		reply := wrapperspb.String("echo:" + in.Value)
		if err := stream.SendMsg(reply); err != nil {
			return err
		}
		reply.Value = "mutated after send" // The client already has its own copy.
	}
}

func localEcho(t *testing.T, opts Options) (*Gateway, *echo) {
	t.Helper()
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	g := New(server, opts)
	impl := &echo{t: t, canceled: make(chan struct{})}
	if err := g.Register(Service{Name: "test.Echo", Install: func(s grpc.ServiceRegistrar) { s.RegisterService(&echoDesc, impl) }}); err != nil {
		t.Fatal(err)
	}
	if _, ok := server.GetServiceInfo()["test.Echo"]; !ok {
		t.Fatal("in-process registration skipped the native server")
	}
	return g, impl
}

// The gateway calls a service with the HTTP client as the peer, when the
// request's RemoteAddr is an IP address and port.
func TestLocalCallerPeer(t *testing.T) {
	g, _ := localEcho(t, Options{})
	r := httptest.NewRequest("GET", "/", nil)
	for remote, want := range map[string]string{"192.0.2.1:4242": "|192.0.2.1:4242|", "pipe": "|inprocess|"} {
		r.RemoteAddr = remote
		out := new(wrapperspb.StringValue)
		if err := g.Conn().Invoke(withClientAddr(t.Context(), r), "/test.Echo/Unary", wrapperspb.String("context"), out); err != nil || out.Value != want {
			t.Errorf("RemoteAddr %q: peer %q, %v", remote, out.Value, err)
		}
	}
	if _, ok := g.Conn().(*inproc.Conn); !ok {
		t.Fatalf("Conn() = %T", g.Conn())
	}
}

// Generated clients and the health service work unchanged in-process, through
// both a unary binding and an SSE subscription.
func TestLocalGateway(t *testing.T) {
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	hs := health.NewServer()
	hs.SetServingStatus("jobs", healthpb.HealthCheckResponse_SERVING)
	gw := New(server, Options{SSE: &sse.Server{InitialResponseDelay: -1, HeartbeatInterval: -1}})
	client := healthpb.NewHealthClient(gw.Conn())
	err := gw.Register(Service{
		Name:    "grpc.health.v1.Health",
		Install: func(s grpc.ServiceRegistrar) { healthpb.RegisterHealthServer(s, hs) },
		Bindings: []Binding{
			Unary("GET /health/{service}", client.Check),
			SSE("GET /health/{service}/watch", client.Watch, nil),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{
		"/health/jobs":    `{"status":"SERVING"}`,
		"/health/missing": `"detail":"unknown service"`,
	} {
		w := httptest.NewRecorder()
		gw.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if !strings.Contains(w.Body.String(), want) {
			t.Errorf("GET %s = %d %s, want %s", path, w.Code, w.Body, want)
		}
	}

	srv := httptest.NewServer(gw)
	defer srv.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/health/jobs/watch", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || line != "data: {\"status\":\"SERVING\"}\n" {
		t.Fatalf("first event %q, %v", line, err)
	}
}
