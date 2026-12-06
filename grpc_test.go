package trans

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/errs"
	g "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/descriptorpb"
)

func TestPublicError(t *testing.T) {
	for _, tc := range []struct {
		err     error
		code    codes.Code
		message string
	}{
		{nil, codes.OK, ""},
		{errors.New("secret"), codes.Internal, "Internal Server Error"},
		{fmt.Errorf("private: %w", status.Error(codes.FailedPrecondition, "try later")), codes.FailedPrecondition, "try later"},
		{fmt.Errorf("private: %w", context.Canceled), codes.Canceled, "context canceled"},
		{fmt.Errorf("private: %w", context.DeadlineExceeded), codes.DeadlineExceeded, "context deadline exceeded"},
		{errs.New("private", Status(codes.NotFound), errs.Public.Attr("no such item")), codes.NotFound, "no such item"},
		{errs.New("private", Status(codes.Canceled)), codes.Canceled, "Canceled"},
		{errs.New("private", Status(codes.OK)), codes.Internal, "Internal Server Error"},
		{errs.New("private", Status(codes.Code(99))), codes.Internal, "Internal Server Error"},
		// errs.Code is the application's business code, not a gRPC status.
		{errs.New("private", errs.Code.Attr("NOT_FOUND"), errs.Public.Attr("no such item")), codes.Internal, "no such item"},
		{errs.New("private", errs.Code.Attr("USER_NOT_FOUND"), Status(codes.NotFound)), codes.NotFound, "Not Found"},
	} {
		st := status.Convert(PublicError(tc.err))
		if st.Code() != tc.code || st.Message() != tc.message {
			t.Errorf("%v: %v", tc.err, st)
		}
	}
	rec := httptest.NewRecorder()
	(*Gateway)(nil).WriteError(rec, nil, errors.New("secret"))
	if rec.Code != 500 || strings.Contains(rec.Body.String(), "secret") {
		t.Fatal(rec)
	}
	e := errInvalidMessage
	if e.Error() == "" || e.(interface{ WebSocketCloseCode() int }).WebSocketCloseCode() != 1007 {
		t.Fatal(e)
	}
}
func TestBindRequest(t *testing.T) {
	for _, tc := range []struct {
		query, resume string
		path          map[string]string
		last          []string
		code          codes.Code
	}{
		{"number=2", "json_name", map[string]string{"name": "hello"}, []string{"42"}, codes.OK},
		{"number=2", "json_name", nil, nil, codes.OK},
		{"name=2", "", map[string]string{"name": "a"}, nil, codes.OK},
		{"jsonName=evil", "json_name", nil, nil, codes.InvalidArgument},
		{"jsonName=evil", "json_name", nil, []string{"x"}, codes.InvalidArgument},
		{"name=a&name=b", "", nil, nil, codes.InvalidArgument},
		{"unknown=1", "", nil, nil, codes.OK},
		{"number=oops", "", nil, nil, codes.InvalidArgument},
		{"options=hello", "", nil, nil, codes.InvalidArgument},
		{"bad=%xx", "", nil, nil, codes.InvalidArgument},
		{"", "", map[string]string{"number": "NaN"}, nil, codes.InvalidArgument},
		{"", "badfield", nil, nil, codes.Internal},
		{"", "json_name", nil, []string{"1", "2"}, codes.InvalidArgument},
	} {
		r := httptest.NewRequest("GET", "/", nil)
		r.URL.RawQuery = tc.query
		r.Header["Last-Event-Id"] = tc.last
		msg := new(descriptorpb.FieldDescriptorProto)
		err := bindRequest(msg, r, tc.path, bindRule{resumeField: tc.resume})
		if code := status.Code(err); code != tc.code {
			t.Fatalf("%+v: %v", tc, err)
		}
		if err == nil && tc.path != nil && msg.GetName() != tc.path["name"] {
			t.Fatal(msg)
		}
		if err == nil && tc.last != nil && (msg.GetNumber() != 2 || msg.GetJsonName() != "42") {
			t.Fatal(msg)
		}
	}
}
func TestMetadata(t *testing.T) {
	r := httptest.NewRequest("GET", "/", nil)
	const upstream = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	for k, v := range map[string]string{"Authorization": "Bearer ok", "X-Request-Id": "unused", "Traceparent": upstream, "Tracestate": "vendor=upstream", "Cookie": "secret"} {
		r.Header.Set(k, v)
	}
	ctx := outgoingContext(t.Context(), r, defaultForwardKeys, nil)
	md, _ := metadata.FromOutgoingContext(ctx)
	if len(md) != 3 || md.Get("traceparent")[0] != upstream || md.Get("tracestate")[0] != "vendor=upstream" || len(md.Get("x-request-id")) != 0 {
		t.Fatal(md)
	}
	ctx = metadata.NewOutgoingContext(t.Context(), metadata.Pairs("private", "internal"))
	md, _ = metadata.FromOutgoingContext(outgoingContext(ctx, r, defaultForwardKeys, nil))
	if md.Get("private")[0] != "internal" {
		t.Fatal(md)
	}
}

func TestOutgoingTraceParent(t *testing.T) {
	const upstream = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	const active = "00-4bf92f3577b34da6a3ce929d0e0e4736-0807060504030201-00"
	type spanKey struct{}
	// propagate stands in for a TextMapPropagator: it writes the span in
	// ctx, if any, and omits an empty trace state.
	propagate := func(ctx context.Context, c MetadataCarrier) {
		state, ok := ctx.Value(spanKey{}).(string)
		if !ok {
			return
		}
		c.Set("traceparent", active)
		if state != "" {
			c.Set("tracestate", state)
		}
		if c.Get("traceparent") != active || c.Get("missing") != "" || len(c.Keys()) == 0 {
			t.Errorf("carrier = %v", c)
		}
	}
	for _, state := range []string{"", "vendor=active"} {
		t.Run("state="+state, func(t *testing.T) {
			ctx := context.WithValue(t.Context(), spanKey{}, state)
			ctx = metadata.AppendToOutgoingContext(ctx, "tracestate", "vendor=earlier")
			r := httptest.NewRequestWithContext(ctx, "GET", "/", nil)
			r.Header.Set("Traceparent", upstream)
			r.Header.Set("Tracestate", "vendor=upstream")
			md, _ := metadata.FromOutgoingContext(outgoingContext(ctx, r, defaultForwardKeys, propagate))
			if got := md.Get("traceparent"); len(got) != 1 || got[0] != active {
				t.Errorf("traceparent = %v, want HTTP span %s", got, active)
			}
			if got := strings.Join(md.Get("tracestate"), ","); got != state {
				t.Errorf("tracestate = %q, want %q", got, state)
			}
			if r.Header.Get("Traceparent") != upstream {
				t.Fatal("incoming traceparent was modified")
			}
		})
	}
	// Without an active span the incoming headers pass through.
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("Traceparent", upstream)
	md, _ := metadata.FromOutgoingContext(outgoingContext(t.Context(), r, defaultForwardKeys, propagate))
	if got := md.Get("traceparent"); len(got) != 1 || got[0] != upstream {
		t.Errorf("traceparent without a span = %v", got)
	}
	// A carrier alone creates the metadata.
	md, _ = metadata.FromOutgoingContext(outgoingContext(context.WithValue(t.Context(), spanKey{}, ""), httptest.NewRequest("GET", "/", nil), nil, propagate))
	if got := md.Get("traceparent"); len(got) != 1 || got[0] != active {
		t.Errorf("traceparent from the carrier alone = %v", got)
	}
}

func TestEndpointLifecycle(t *testing.T) {
	ep := NewEndpoint("127.0.0.1:0", Options{})
	if ep.Addr() != nil || ep.Wait() == nil {
		t.Fatal("before start")
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := ep.Start(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := ep.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	if err := ep.Start(t.Context()); err == nil {
		t.Fatal("started twice")
	}
	addr := ep.Addr().String()
	portInUse := NewEndpoint(addr, Options{})
	if err := portInUse.Start(t.Context()); err == nil {
		t.Fatal("shared busy port")
	}
	defer portInUse.Close()
	conn, err := g.NewClient(addr, g.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancelDeadline := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancelDeadline()
	client := healthpb.NewHealthClient(conn)
	ep.SetReady(true)
	resp, err := client.Check(ctx, &healthpb.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatal(resp, err)
	}
	ep.SetReady(false)
	watch, err := client.Watch(ctx, &healthpb.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	resp, err = watch.Recv()
	if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatal(resp, err)
	}
	if err := ep.Shutdown(ctx); err != nil {
		t.Fatalf("health watch held graceful shutdown open: %v", err)
	}
	if _, err := watch.Recv(); err == nil {
		t.Fatal("health watch stayed open after shutdown")
	}
	if err := ep.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ep.Wait(); err != nil {
		t.Fatal(err)
	}
	if err := portInUse.Start(ctx); err != nil {
		t.Fatal("bind retry", err)
	}
	if err := portInUse.Shutdown(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := portInUse.Wait(); err != nil {
		t.Fatal(err)
	}
}
func TestUnexpectedListenerExit(t *testing.T) {
	ep := NewEndpoint("127.0.0.1:0", Options{})
	if err := ep.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := ep.listener.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ep.Wait(); !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	ep.Close()
}

func TestStartStoppedServer(t *testing.T) {
	ep := NewEndpoint("127.0.0.1:0", Options{})
	ep.Server().Stop()
	if err := ep.Start(t.Context()); !errors.Is(err, g.ErrServerStopped) {
		t.Fatal(err)
	}
}

func TestHTTPStatusMapping(t *testing.T) {
	for code, want := range map[codes.Code]int{
		codes.OK: 200, codes.Canceled: 499, codes.Unknown: 500,
		codes.InvalidArgument: 400, codes.DeadlineExceeded: 504, codes.NotFound: 404,
		codes.AlreadyExists: 409, codes.PermissionDenied: 403, codes.ResourceExhausted: 429,
		codes.FailedPrecondition: 400, codes.Aborted: 409, codes.OutOfRange: 400,
		codes.Unimplemented: 501, codes.Internal: 500, codes.Unavailable: 503,
		codes.DataLoss: 500, codes.Unauthenticated: 401,
	} {
		if got := httpStatus(code); got != want {
			t.Errorf("httpStatus(%s) = %d, want %d", code, got, want)
		}
	}
}

func TestUpstreamMessagesThroughEndpoint(t *testing.T) {
	ep := NewEndpoint("127.0.0.1:0", Options{})
	if err := ep.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := closed.Addr().String()
	closed.Close()

	for _, tc := range []struct {
		name, addr, code, detail string
		status                   int
	}{
		// The endpoint filtered and marked the status, so its message is public.
		{"backend status", ep.Addr().String(), "NOT_FOUND", "unknown service", 404},
		// grpc-go created this status while dialing. Its message names the address.
		{"client status", deadAddr, "UNAVAILABLE", "Service Unavailable", 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := g.NewClient(tc.addr, g.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			server := g.NewServer()
			defer server.Stop()
			gw := NewGateway(server, Options{Conn: conn})
			err = gw.Register(Service{Name: "test.Health", Install: func(g.ServiceRegistrar) {},
				Bindings: []Binding{Unary("GET /health/{service}", healthpb.NewHealthClient(conn).Check)}})
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			gw.ServeHTTP(w, httptest.NewRequest("GET", "/health/missing", nil))
			body := w.Body.String()
			if w.Code != tc.status || !strings.Contains(body, `"code":"`+tc.code+`"`) || !strings.Contains(body, `"detail":"`+tc.detail+`"`) ||
				strings.Contains(body, deadAddr) {
				t.Fatalf("response = %d %s", w.Code, body)
			}
		})
	}
}

// NewEndpoint installs the interceptors from Options on the native server,
// after its own error filter, and applies further server options.
func TestEndpointOptions(t *testing.T) {
	var calls atomic.Int32
	opts := Options{UnaryInterceptors: []g.UnaryServerInterceptor{
		func(ctx context.Context, req any, _ *g.UnaryServerInfo, handler g.UnaryHandler) (any, error) {
			calls.Add(1)
			return handler(ctx, req)
		},
	}}
	ep := NewEndpoint("127.0.0.1:0", opts, g.MaxRecvMsgSize(1<<10))
	if err := ep.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	ep.SetReady(true)
	conn, err := g.NewClient(ep.Addr().String(), g.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := healthpb.NewHealthClient(conn)
	if _, err := client.Check(t.Context(), &healthpb.HealthCheckRequest{}); err != nil || calls.Load() != 1 {
		t.Fatalf("Check: %v, interceptor calls %d", err, calls.Load())
	}
	big := &healthpb.HealthCheckRequest{Service: strings.Repeat("x", 2<<10)}
	if _, err := client.Check(t.Context(), big); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("oversized request: %v", err)
	}
}
