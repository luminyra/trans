package rest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/sse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// echoClient is what protoc-gen-go-grpc would generate for test.Echo.
type echoClient struct{ conn grpc.ClientConnInterface }

func (c echoClient) Unary(ctx context.Context, in *wrapperspb.StringValue, opts ...grpc.CallOption) (*wrapperspb.StringValue, error) {
	out := new(wrapperspb.StringValue)
	if err := c.conn.Invoke(ctx, "/test.Echo/Unary", in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

// localEchoHTTP serves test.Echo/Unary in-process at POST /echo and GET /echo/{value}.
func localEchoHTTP(t *testing.T, opts Options) *Gateway {
	t.Helper()
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	g := New(server, opts)
	client := echoClient{g.Conn()}
	impl := &echo{t: t, canceled: make(chan struct{})}
	err := g.Register(Service{
		Name:    "test.Echo",
		Install: func(s grpc.ServiceRegistrar) { s.RegisterService(&echoDesc, impl) },
		Bindings: []Binding{
			Unary("POST /echo", client.Unary, Body("*")),
			Unary("GET /echo/{value}", client.Unary),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func serve(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func TestRequestBodyLimits(t *testing.T) {
	small := localEchoHTTP(t, Options{MaxRequestBytes: 16})
	unlimited := localEchoHTTP(t, Options{MaxRequestBytes: -1})
	big := `"` + strings.Repeat("x", 64) + `"`
	post := func(body string) *http.Request {
		r := httptest.NewRequest("POST", "/echo", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		return r
	}
	chunked := func(body string) *http.Request {
		r := post(body)
		r.Body = io.NopCloser(strings.NewReader(body))
		r.ContentLength = -1 // Unknown length, as with chunked encoding.
		return r
	}
	withType := func(ct string) *http.Request {
		r := post(`"hi"`)
		if ct == "" {
			r.Header.Del("Content-Type")
		} else {
			r.Header.Set("Content-Type", ct)
		}
		return r
	}
	for _, tc := range []struct {
		name string
		g    *Gateway
		r    *http.Request
		code int
		body string
	}{
		{"within limit", small, post(`"hi"`), 200, `"hi"`},
		{"declared length over limit", small, post(big), 413, `"code":"RESOURCE_EXHAUSTED"`},
		{"unknown length over limit", small, chunked(big), 413, `"code":"RESOURCE_EXHAUSTED"`},
		{"no limit", unlimited, post(big), 200, "xxxx"},
		{"missing type", small, withType(""), 415, `"status":415`},
		{"json media type", small, withType("application/json; charset=utf-8"), 200, `"hi"`},
		{"json suffix", small, withType("application/merge-patch+json"), 200, `"hi"`},
		{"form", small, withType("application/x-www-form-urlencoded"), 415, `"status":415`},
		{"text", small, withType("text/plain"), 415, `"code":"INVALID_ARGUMENT"`},
		{"malformed type", small, withType("application/"), 415, `"status":415`},
	} {
		w := serve(tc.g, tc.r)
		if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.body) {
			t.Errorf("%s: %d %s", tc.name, w.Code, w.Body)
		}
	}
	if (Options{}).maxRequestBytes() != 4<<20 {
		t.Fatal("default request limit")
	}
}

func TestUnaryTimeouts(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want time.Duration
		ok   bool
	}{
		{"1H", time.Hour, true}, {"2M", 2 * time.Minute, true}, {"3S", 3 * time.Second, true},
		{"100m", 100 * time.Millisecond, true}, {"5u", 5 * time.Microsecond, true}, {"7n", 7, true},
		{"99999999H", math.MaxInt64, true},
		{"", 0, false}, {"S", 0, false}, {"1", 0, false}, {"1s", 0, false}, {"-1S", 0, false},
		{"+1S", 0, false}, {"123456789S", 0, false}, {"1.5S", 0, false},
	} {
		if got, ok := parseGRPCTimeout(tc.in); got != tc.want || ok != tc.ok {
			t.Errorf("parseGRPCTimeout(%q) = %v, %v", tc.in, got, ok)
		}
	}

	g := localEchoHTTP(t, Options{UnaryTimeout: 20 * time.Millisecond})
	for _, tc := range []struct {
		path, header string
		code         int
	}{
		{"/echo/block", "", http.StatusGatewayTimeout},
		{"/echo/ignore%20deadline", "", http.StatusGatewayTimeout}, // The handler ignores its context.
		{"/echo/fast", "", 200},
		{"/echo/fast", "1H", 200}, // The configured timeout still applies.
		{"/echo/block", "1m", http.StatusGatewayTimeout},
		{"/echo/fast", "soon", http.StatusBadRequest},
	} {
		r := httptest.NewRequest("GET", tc.path, nil)
		if tc.header != "" {
			r.Header.Set("Grpc-Timeout", tc.header)
		}
		if w := serve(g, r); w.Code != tc.code {
			t.Errorf("%s with %q: %d %s", tc.path, tc.header, w.Code, w.Body)
		}
	}

	// Without UnaryTimeout, a Grpc-Timeout header alone bounds the call.
	open := localEchoHTTP(t, Options{})
	r := httptest.NewRequest("GET", "/echo/block", nil)
	r.Header.Set("Grpc-Timeout", "10m")
	if w := serve(open, r); w.Code != http.StatusGatewayTimeout {
		t.Fatalf("header timeout: %d %s", w.Code, w.Body)
	}
}

// A zero Grpc-Timeout means the call is already late; it must not lift
// UnaryTimeout. Without any timeout, the context is still cancelable.
func TestUnaryContextZeroTimeout(t *testing.T) {
	for _, header := range []string{"0n", "0S", "1n"} {
		r := httptest.NewRequest("GET", "/", nil)
		r.Header.Set("Grpc-Timeout", header)
		ctx, cancel, err := unaryContext(r, 30*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > time.Second {
			t.Errorf("Grpc-Timeout %s: deadline %v, %v", header, deadline, ok)
		}
		cancel()
	}
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("Grpc-Timeout", "0n")
	ctx, cancel, _ := unaryContext(r, 0)
	if _, ok := ctx.Deadline(); !ok {
		t.Error("Grpc-Timeout 0n without UnaryTimeout has no deadline")
	}
	cancel()
	ctx, cancel, _ = unaryContext(httptest.NewRequest("GET", "/", nil), 0)
	cancel()
	if ctx.Err() == nil {
		t.Error("cancel did not cancel the context")
	}

	g := localEchoHTTP(t, Options{UnaryTimeout: time.Minute})
	r = httptest.NewRequest("GET", "/echo/block", nil)
	r.Header.Set("Grpc-Timeout", "0n")
	if w := serve(g, r); w.Code != http.StatusGatewayTimeout {
		t.Fatalf("Grpc-Timeout 0n: %d %s", w.Code, w.Body)
	}
}

// recordingStats records the events of every RPC it observes.
type recordingStats struct {
	mu     sync.Mutex
	events []string
}

type statsKey struct{}

func (h *recordingStats) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	return context.WithValue(ctx, statsKey{}, info.FullMethodName)
}

func (h *recordingStats) HandleRPC(ctx context.Context, s stats.RPCStats) {
	if ctx.Value(statsKey{}) == nil {
		panic("HandleRPC without the TagRPC context")
	}
	name := strings.TrimPrefix(fmt.Sprintf("%T", s), "*stats.")
	switch s := s.(type) {
	case *stats.Begin:
		name += fmt.Sprintf("(%v,%v)", s.IsClientStream, s.IsServerStream)
	case *stats.InHeader:
		name += "(" + strings.Join(s.Header.Get("x-tenant"), ",") + ")"
	case *stats.InPayload:
		name += fmt.Sprintf("(%d)", s.Length)
	case *stats.End:
		name += "(" + status.Code(s.Error).String() + ")"
	}
	h.mu.Lock()
	h.events = append(h.events, name)
	h.mu.Unlock()
}

func (h *recordingStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (h *recordingStats) HandleConn(context.Context, stats.ConnStats) {}

func (h *recordingStats) take() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	events := strings.Join(h.events, " ")
	h.events = nil
	return events
}

func TestLocalStatsHandlers(t *testing.T) {
	h := new(recordingStats)
	opts := Options{RPC: rpc.Options{StatsHandlers: []stats.Handler{h}}}
	if len(opts.RPC.ServerOptions()) != 3 { // unary chain, stream chain, stats handler
		t.Fatal("ServerOptions omitted the stats handler")
	}
	var tagged bool
	opts.RPC.UnaryInterceptors = []grpc.UnaryServerInterceptor{func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		tagged = ctx.Value(statsKey{}) != nil
		return handler(ctx, req)
	}}
	g, _ := localEcho(t, opts)
	ctx := metadata.AppendToOutgoingContext(t.Context(), "x-tenant", "shop")
	if err := g.Conn().Invoke(ctx, "/test.Echo/Unary", wrapperspb.String("hi"), new(wrapperspb.StringValue)); err != nil {
		t.Fatal(err)
	}
	if got := h.take(); got != "Begin(false,false) InHeader(shop) InPayload(4) OutHeader OutPayload OutTrailer End(OK)" || !tagged {
		t.Fatalf("unary events %q, tagged %v", got, tagged)
	}
	_ = g.Conn().Invoke(t.Context(), "/test.Echo/Unary", wrapperspb.String("fail"), new(wrapperspb.StringValue))
	if got := h.take(); got != "Begin(false,false) InHeader() InPayload(6) OutTrailer End(NotFound)" {
		t.Fatalf("failed unary events %q", got)
	}

	stream, err := g.Conn().NewStream(t.Context(), &echoDesc.Streams[0], "/test.Echo/Bidi")
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.SendMsg(wrapperspb.String("a"))
	_ = stream.RecvMsg(new(wrapperspb.StringValue))
	_ = stream.CloseSend()
	for stream.RecvMsg(new(wrapperspb.StringValue)) == nil {
	}
	if got := h.take(); got != "Begin(true,true) InHeader() OutHeader InPayload(3) OutPayload OutPayload OutTrailer End(OK)" {
		t.Fatalf("stream events %q", got)
	}
}

func TestPanicRecovery(t *testing.T) {
	g := localEchoHTTP(t, Options{})
	w := serve(g, httptest.NewRequest("GET", "/echo/panic", nil))
	if w.Code != 500 || !strings.Contains(w.Body.String(), `"code":"INTERNAL"`) || strings.Contains(w.Body.String(), "handler bug") {
		t.Fatalf("unary panic: %d %s", w.Code, w.Body)
	}

	local, _ := localEcho(t, Options{})
	stream, err := local.Conn().NewStream(t.Context(), &echoDesc.Streams[0], "/test.Echo/Bidi")
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.SendMsg(wrapperspb.String("panic"))
	if err := stream.RecvMsg(new(wrapperspb.StringValue)); status.Code(err) != codes.Internal || strings.Contains(err.Error(), "stream bug") {
		t.Fatalf("stream panic: %v", err)
	}

	// Network calls recover the same way.
	ep := rpc.NewEndpoint("127.0.0.1:0", rpc.Options{})
	ep.Server().RegisterService(&echoDesc, &echo{t: t})
	if err := ep.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	conn, err := grpc.NewClient(ep.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := (echoClient{conn}).Unary(t.Context(), wrapperspb.String("panic")); status.Code(err) != codes.Internal {
		t.Fatalf("network panic: %v", err)
	}
	ns, err := conn.NewStream(t.Context(), &echoDesc.Streams[0], "/test.Echo/Bidi")
	if err != nil {
		t.Fatal(err)
	}
	_ = ns.SendMsg(wrapperspb.String("panic"))
	if err := ns.RecvMsg(new(wrapperspb.StringValue)); status.Code(err) != codes.Internal {
		t.Fatalf("network stream panic: %v", err)
	}
}

// A server built with Options.ServerOptions behaves like an Endpoint: errors
// are filtered with rpc.Public and panics fail only their RPC.
func TestServerOptionsFilterAndRecover(t *testing.T) {
	var ran bool
	opts := rpc.Options{UnaryInterceptors: []grpc.UnaryServerInterceptor{func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ran = true
		return handler(ctx, req)
	}}}
	server := grpc.NewServer(opts.ServerOptions()...)
	server.RegisterService(&echoDesc, &echo{t: t})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go server.Serve(listener)
	defer server.Stop()
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := echoClient{conn}
	if _, err := client.Unary(t.Context(), wrapperspb.String("private")); status.Code(err) != codes.Internal || strings.Contains(err.Error(), "hunter2") {
		t.Fatalf("private error: %v", err)
	}
	if _, err := client.Unary(t.Context(), wrapperspb.String("panic")); status.Code(err) != codes.Internal || strings.Contains(err.Error(), "handler bug") {
		t.Fatalf("panic: %v", err)
	}
	if _, err := client.Unary(t.Context(), wrapperspb.String("fail")); status.Code(err) != codes.NotFound {
		t.Fatalf("status error: %v", err)
	}
	if !ran {
		t.Fatal("ServerOptions omitted the configured interceptor")
	}
}

func TestForwardHeaders(t *testing.T) {
	g := localEchoHTTP(t, Options{ForwardHeaders: []string{"X-Tenant", "authorization"}})
	r := httptest.NewRequest("GET", "/echo/headers", nil)
	r.Header.Set("X-Tenant", "acme")
	r.Header.Set("Authorization", "Bearer t")
	if w := serve(g, r); !strings.Contains(w.Body.String(), `"acme|Bearer t"`) {
		t.Fatalf("forwarded %s", w.Body)
	}
	if len(g.forward) != len(defaultForwardKeys)+1 {
		t.Fatalf("forward keys %v", g.forward)
	}
	// gRPC metadata carries only printable ASCII; both connection kinds
	// reject other values the same way.
	for _, value := range []string{"Bearer caf\xe9", "Bearer a\tb"} {
		bad := httptest.NewRequest("GET", "/echo/headers", nil)
		bad.Header.Set("X-Tenant", value)
		if w := serve(g, bad); w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "X-Tenant has an invalid value") {
			t.Fatalf("%q forwarded: %d %s", value, w.Code, w.Body)
		}
	}

	// The parent context's metadata is not modified.
	parent := metadata.NewOutgoingContext(t.Context(), metadata.Pairs("keep", "1"))
	md, _ := metadata.FromOutgoingContext(g.outgoing(parent, r))
	original, _ := metadata.FromOutgoingContext(parent)
	if md.Get("x-tenant")[0] != "acme" || md.Get("keep")[0] != "1" || len(original) != 1 {
		t.Fatalf("outgoing %v, parent %v", md, original)
	}

	for _, name := range []string{"", "X Tenant", "Grpc-Timeout", "X-Data-Bin", "Connection", "Content-Type", "Cookie", "Host"} {
		g := New(grpc.NewServer(), Options{ForwardHeaders: []string{name}})
		if err := g.Register(Service{Name: "s", Install: func(grpc.ServiceRegistrar) {}}); err == nil {
			t.Errorf("forwarding %q was accepted", name)
		}
	}
}

func TestConsistentJSON(t *testing.T) {
	fake := &fakeHealthStream{}
	ws := jsonStream{messageStream{
		ClientStream: fake, marshal: marshalOptions(nil), unmarshal: unmarshalOptions(nil),
		newRequest:  func() proto.Message { return new(healthpb.HealthCheckRequest) },
		newResponse: func() proto.Message { return new(healthpb.HealthCheckResponse) },
	}}
	// Responses include default values, as Unary responses do.
	if data, err := ws.Recv(); err != nil || string(data) != `{"status":"UNKNOWN"}` {
		t.Fatalf("WebSocket response %s, %v", data, err)
	}
	// Requests ignore unknown fields, as Unary request bodies do.
	if err := ws.Send([]byte(`{"service":"jobs","addedLater":1}`)); err != nil || fake.sent != "jobs" {
		t.Fatalf("WebSocket request: %v", err)
	}
}

type fakeHealthStream struct {
	grpc.ClientStream
	sent string
}

func (*fakeHealthStream) RecvMsg(any) error { return nil }

func (f *fakeHealthStream) SendMsg(in any) error {
	f.sent = in.(*healthpb.HealthCheckRequest).Service
	return nil
}

func TestGatewayShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sseServer := &sse.Server{InitialResponseDelay: -1, HeartbeatInterval: -1}
		g := New(nil, Options{SSE: sseServer, WebSocket: shutdownWS{}})
		release, entered := make(chan struct{}), make(chan struct{})
		err := g.Register(Service{Name: "s", Install: func(grpc.ServiceRegistrar) {}, Bindings: []Binding{
			newBinding("GET", "/slow", noAdapter, func(_ *Gateway, w http.ResponseWriter, _ *http.Request, _ map[string]string) {
				close(entered)
				<-release
				w.WriteHeader(http.StatusNoContent)
			}),
		}})
		if err != nil {
			t.Fatal(err)
		}
		slow := make(chan int)
		go func() { slow <- serve(g, httptest.NewRequest("GET", "/slow", nil)).Code }()
		<-entered

		expired, cancel := context.WithCancel(t.Context())
		cancel()
		if err := g.Shutdown(expired); !errors.Is(err, context.Canceled) {
			t.Fatalf("shutdown with a request in progress: %v", err)
		}
		if w := serve(g, httptest.NewRequest("GET", "/slow", nil)); w.Code != http.StatusServiceUnavailable || w.Header().Get("Connection") != "close" {
			t.Fatalf("request while draining: %d %v", w.Code, w.Header())
		}

		done := make(chan error)
		go func() { done <- g.Shutdown(t.Context()) }()
		synctest.Wait() // Shutdown is waiting for the slow request.
		close(release)
		if code := <-slow; code != http.StatusNoContent {
			t.Fatalf("request in progress: %d", code)
		}
		if err := <-done; !errors.Is(err, errWSShutdown) {
			t.Fatalf("shutdown: %v", err)
		}
		r := httptest.NewRequest("GET", "/events", nil)
		w := httptest.NewRecorder()
		sseServer.Serve(w, r, func(context.Context, sse.Emitter) error { return nil }, (*Gateway)(nil).WriteError)
		if w.Code != http.StatusServiceUnavailable {
			t.Fatalf("SSE server was not drained: %d", w.Code)
		}
		if err := New(nil, Options{}).Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

var errWSShutdown = errors.New("websocket shutdown called")

func TestConcurrentGatewayShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		g := gatewayWithBindings(t, Options{}, newBinding("GET", "/slow", noAdapter,
			func(_ *Gateway, w http.ResponseWriter, _ *http.Request, _ map[string]string) {
				<-release
				w.WriteHeader(http.StatusNoContent)
			}))
		go serve(g, httptest.NewRequest("GET", "/slow", nil))
		synctest.Wait()

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		stopped := make(chan error, 2)
		for range 2 {
			go func() { stopped <- g.Shutdown(ctx) }()
		}
		synctest.Wait()
		if len(stopped) != 0 {
			t.Fatal("Shutdown returned while the request was active")
		}
		close(release)
		for range 2 {
			if err := <-stopped; err != nil {
				t.Errorf("Shutdown after the request finished: %v", err)
			}
		}
		cancel()
		if err := g.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown on an already drained gateway: %v", err)
		}
	})
}

type shutdownWS struct{}

func (shutdownWS) Serve(http.ResponseWriter, *http.Request, func(context.Context) (WebSocketStream, error), func(http.ResponseWriter, *http.Request, error)) {
}
func (shutdownWS) Shutdown(context.Context) error { return errWSShutdown }

func TestCrossOriginProtection(t *testing.T) {
	crossSite := func(target, contentType, body string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, target, strings.NewReader(body))
		if contentType != "" {
			r.Header.Set("Content-Type", contentType)
		}
		r.Header.Set("Sec-Fetch-Site", "cross-site")
		return r
	}
	g := localEchoHTTP(t, Options{})
	for _, tc := range []struct {
		name string
		r    *http.Request
	}{
		{"form without a body", crossSite("/echo", "application/x-www-form-urlencoded", "")},
		{"text without a body", crossSite("/echo", "text/plain", "")},
		{"no content type", crossSite("/echo", "", "")},
		{"json body", crossSite("/echo", "application/json", `"hi"`)},
		{"unknown route", crossSite("/missing", "application/x-www-form-urlencoded", "")},
	} {
		if w := serve(g, tc.r); w.Code != http.StatusForbidden {
			t.Errorf("%s: status %d, want 403", tc.name, w.Code)
		}
	}
	sameOrigin := crossSite("/echo", "application/json", `"hi"`)
	sameOrigin.Header.Set("Sec-Fetch-Site", "same-origin")
	if w := serve(g, sameOrigin); w.Code != http.StatusOK {
		t.Errorf("same-origin POST: status %d", w.Code)
	}
	get := httptest.NewRequest(http.MethodGet, "/echo/hi", nil)
	get.Header.Set("Sec-Fetch-Site", "cross-site")
	if w := serve(g, get); w.Code != http.StatusOK {
		t.Errorf("cross-site GET: status %d", w.Code)
	}

	trusted := http.NewCrossOriginProtection()
	if err := trusted.AddTrustedOrigin("https://app.example.com"); err != nil {
		t.Fatal(err)
	}
	r := crossSite("/echo", "application/json", `"hi"`)
	r.Header.Set("Origin", "https://app.example.com")
	if w := serve(localEchoHTTP(t, Options{CrossOrigin: trusted}), r); w.Code != http.StatusOK {
		t.Errorf("trusted origin: status %d", w.Code)
	}
	if w := serve(localEchoHTTP(t, Options{AllowCrossOrigin: true}), crossSite("/echo", "application/json", `"hi"`)); w.Code != http.StatusOK {
		t.Errorf("AllowCrossOrigin: status %d", w.Code)
	}
}
