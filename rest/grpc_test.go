package rest

import (
	"context"
	"errors"
	"net"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luminyra/trans/rpc"
	g "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/descriptorpb"
)

func TestSafeGatewayError(t *testing.T) {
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
		{"", "json_name", nil, []string{"1", "2"}, codes.InvalidArgument},
	} {
		r := httptest.NewRequest("GET", "/", nil)
		r.URL.RawQuery = tc.query
		r.Header["Last-Event-Id"] = tc.last
		msg := new(descriptorpb.FieldDescriptorProto)
		err := bindRequest(msg, r, tc.path, testRule(t, msg, "", tc.resume, tc.path))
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
func TestCompileRuleErrors(t *testing.T) {
	desc := new(descriptorpb.FieldDescriptorProto).ProtoReflect().Descriptor()
	if _, err := compileRule(desc, "", "badfield", nil); err == nil {
		t.Fatal("compiled an unknown resume field")
	}
	if _, err := compileRule(desc, "", "json_name", []string{"jsonName"}); err == nil {
		t.Fatal("compiled a path field bound twice")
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
	propagate := func(ctx context.Context, c rpc.MetadataCarrier) {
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

func TestUpstreamMessagesThroughEndpoint(t *testing.T) {
	ep := rpc.NewEndpoint("127.0.0.1:0", rpc.Options{})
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
			gw := New(server, Options{Conn: conn})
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
