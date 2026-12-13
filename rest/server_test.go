package rest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
)

// serverEchoDesc is a one-method service that answers SERVING for "up".
var serverEchoDesc = grpc.ServiceDesc{
	ServiceName: "test.Echo",
	HandlerType: (*any)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Check",
		Handler: func(_ any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			in := new(healthpb.HealthCheckRequest)
			if err := dec(in); err != nil {
				return nil, err
			}
			handle := func(_ context.Context, req any) (any, error) {
				if req.(*healthpb.HealthCheckRequest).GetService() != "up" {
					return nil, errors.New("down")
				}
				return &healthpb.HealthCheckResponse{Status: healthpb.HealthCheckResponse_SERVING}, nil
			}
			return interceptor(ctx, in, &grpc.UnaryServerInfo{FullMethod: "/test.Echo/Check"}, handle)
		},
	}},
}

func registerEcho(t *testing.T, gw *Gateway) {
	t.Helper()
	check := func(ctx context.Context, in *healthpb.HealthCheckRequest, opts ...grpc.CallOption) (*healthpb.HealthCheckResponse, error) {
		out := new(healthpb.HealthCheckResponse)
		return out, gw.Conn().Invoke(ctx, "/test.Echo/Check", in, out, opts...)
	}
	err := gw.Register(Service{
		Name:     "test.Echo",
		Install:  func(s grpc.ServiceRegistrar) { s.RegisterService(&serverEchoDesc, struct{}{}) },
		Bindings: []Binding{Unary("GET /v1/echo/{service}", check)},
	})
	if err != nil {
		t.Fatal(err)
	}
}

type countingStats struct {
	stats.Handler
	rpcs atomic.Int32
}

func (c *countingStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	c.rpcs.Add(1)
	return ctx
}
func (*countingStats) HandleRPC(context.Context, stats.RPCStats)                         {}
func (*countingStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (*countingStats) HandleConn(context.Context, stats.ConnStats)                       {}

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func TestServer(t *testing.T) {
	var calls, wrapped, routed atomic.Int32
	var order []string
	counter := &countingStats{}
	server := NewServer(ServerOptions{
		GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0",
		Middleware: []mw.Server{mw.Log(nil, mw.LogConfig{}), {
			Unary: func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
				calls.Add(1)
				return h(ctx, req)
			},
		}},
		WrapGateway: func(h http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Gateway", "1")
				h.ServeHTTP(w, r)
			})
		},
		Handlers: map[string]http.Handler{"GET /extra": http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("extra")) })},
		HTTPMiddleware: []func(http.Handler) http.Handler{
			func(h http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { order = append(order, "outer"); h.ServeHTTP(w, r) })
			},
			func(h http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { order = append(order, "inner"); h.ServeHTTP(w, r) })
			},
		},
		Instrumentation: Instrumentation{
			HTTP: func(h http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					wrapped.Add(1)
					order = append(order, "ins")
					h.ServeHTTP(w, r)
				})
			},
			StatsHandlers: []stats.Handler{counter},
			Route:         func(*http.Request, string) { routed.Add(1) },
		},
	})
	registerEcho(t, server.Gateway())
	if server.HTTPAddr() != nil || server.Wait() == nil {
		t.Fatal("an unstarted server reports an address or waits")
	}
	if err := server.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	waited := make(chan error, 1)
	go func() { waited <- server.Wait() }()
	base := "http://" + server.HTTPAddr().String()

	if code, body := get(t, base+"/livez"); code != 200 || body != "ok" {
		t.Errorf("livez: %d %s", code, body)
	}
	if code, _ := get(t, base+"/readyz"); code != http.StatusServiceUnavailable {
		t.Errorf("readyz before SetReady: %d", code)
	}
	server.SetReady(true)
	if code, _ := get(t, base+"/readyz"); code != 200 {
		t.Errorf("readyz after SetReady: %d", code)
	}
	if code, body := get(t, base+"/extra"); code != 200 || body != "extra" {
		t.Errorf("extra: %d %s", code, body)
	}
	order = nil
	resp, err := http.Get(base + "/v1/echo/up")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || !strings.Contains(string(body), "SERVING") || resp.Header.Get("X-Gateway") != "1" {
		t.Errorf("gateway: %d %s %v", resp.StatusCode, body, resp.Header)
	}
	if strings.Join(order, ",") != "ins,outer,inner" {
		t.Errorf("HTTP middleware order: %v", order)
	}

	conn, err := grpc.NewClient(server.GRPCAddr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	out := new(healthpb.HealthCheckResponse)
	if err := conn.Invoke(t.Context(), "/test.Echo/Check", &healthpb.HealthCheckRequest{Service: "up"}, out); err != nil || out.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("native call: %v %v", out, err)
	}
	health, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{})
	if err != nil || health.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Errorf("gRPC health: %v %v", health, err)
	}
	// The health checks bypass the HTTP instrumentation: only /extra and
	// the gateway call were wrapped.
	if calls.Load() != 3 || routed.Load() != 1 || wrapped.Load() != 2 || counter.rpcs.Load() < 2 {
		t.Errorf("calls %d, routed %d, wrapped %d, stats %d", calls.Load(), routed.Load(), wrapped.Load(), counter.rpcs.Load())
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-waited; err != nil {
		t.Fatalf("Wait after Shutdown: %v", err)
	}
}

func TestServerCustomReadyAndClose(t *testing.T) {
	server := NewServer(ServerOptions{
		GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0",
		Ready:             http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("custom")) }),
		ReadHeaderTimeout: time.Second,
		IdleTimeout:       time.Minute,
	})
	if server.http.ReadHeaderTimeout != time.Second || server.http.IdleTimeout != time.Minute {
		t.Errorf("timeouts = %v, %v", server.http.ReadHeaderTimeout, server.http.IdleTimeout)
	}
	if d := NewServer(ServerOptions{}).http.IdleTimeout; d != 2*time.Minute {
		t.Errorf("default IdleTimeout = %v", d)
	}
	if err := server.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, body := get(t, "http://"+server.HTTPAddr().String()+"/readyz"); body != "custom" {
		t.Errorf("readyz = %q", body)
	}
	if err := server.Close(); err != nil {
		t.Fatal(err)
	}
	if err := server.Wait(); err != nil {
		t.Fatalf("Wait after Close: %v", err)
	}
}

// The server sets the gateway's RPC options, Propagate and Route; setting
// them in ServerOptions.Gateway panics instead of being ignored.
func TestServerRejectsGatewayFieldsItSets(t *testing.T) {
	for name, gw := range map[string]Options{
		"RPC":       {RPC: rpc.Options{StatsHandlers: []stats.Handler{nil}}},
		"Propagate": {Propagate: func(context.Context, rpc.MetadataCarrier) {}},
		"Route":     {Route: func(*http.Request, string) {}},
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Gateway.%s was accepted", name)
				}
			}()
			NewServer(ServerOptions{GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0", Gateway: gw})
		}()
	}
}

// Behind a trusted proxy, middleware and the gateway's RPCs see the
// client that the proxy reports, and probes skip the HTTP middleware.
func TestServerTrustedProxies(t *testing.T) {
	var seen, logged []string
	server := NewServer(ServerOptions{
		GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0",
		TrustedProxies: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")},
		Middleware: []mw.Server{{
			Unary: func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
				p, _ := peer.FromContext(ctx)
				seen = append(seen, p.Addr.String())
				return h(ctx, req)
			},
		}},
		HTTPMiddleware: []func(http.Handler) http.Handler{func(h http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				logged = append(logged, r.URL.Path+" "+r.RemoteAddr)
				h.ServeHTTP(w, r)
			})
		}},
	})
	registerEcho(t, server.Gateway())
	if err := server.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	server.SetReady(true)
	base := "http://" + server.HTTPAddr().String()
	req, _ := http.NewRequest("GET", base+"/v1/echo/up", nil)
	req.Header.Set("X-Forwarded-For", "198.51.100.7")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	for _, probe := range []string{"/livez", "/readyz"} {
		if code, _ := get(t, base+probe); code != 200 {
			t.Errorf("%s: %d", probe, code)
		}
	}
	if len(seen) != 1 || seen[0] != "198.51.100.7:0" {
		t.Errorf("RPC peers %v, want the forwarded client", seen)
	}
	if len(logged) != 1 || logged[0] != "/v1/echo/up 198.51.100.7:0" {
		t.Errorf("HTTP middleware saw %v", logged)
	}
}

// A busy HTTP port fails Start and releases the gRPC listener.
func TestServerStartFailure(t *testing.T) {
	busy := NewServer(ServerOptions{GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0"})
	if err := busy.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	server := NewServer(ServerOptions{GRPCAddr: "127.0.0.1:0", HTTPAddr: busy.HTTPAddr().String()})
	if err := server.Start(t.Context()); err == nil {
		t.Fatal("Start succeeded on a busy port")
	}
	if server.GRPCAddr() == nil {
		return
	}
	bad := NewServer(ServerOptions{GRPCAddr: busy.GRPCAddr().String(), HTTPAddr: "127.0.0.1:0"})
	if err := bad.Start(t.Context()); err == nil {
		t.Fatal("Start succeeded on a busy gRPC port")
	}
}

// When gRPC stops on its own, Wait closes HTTP and reports the failure.
func TestServerWaitOnFailure(t *testing.T) {
	server := NewServer(ServerOptions{GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0"})
	if err := server.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	server.endpoint.Server().Stop() // as if serving failed
	done := make(chan error, 1)
	go func() { done <- server.Wait() }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not return")
	}
	server.Close()

	// When HTTP fails, Wait closes gRPC and reports the failure.
	server = NewServer(ServerOptions{GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0"})
	if err := server.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	server.listener.Close()
	go func() { done <- server.Wait() }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Wait after an HTTP failure returned nil")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not return")
	}
}
