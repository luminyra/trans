package rpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
	g "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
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
		{errs.New("private", trans.Status(trans.NotFound), errs.Public.Attr("no such item")), codes.NotFound, "no such item"},
		{errs.New("private", trans.Status(trans.Canceled)), codes.Canceled, "Canceled"},
		{errs.New("private", trans.Status(trans.OK)), codes.Internal, "Internal Server Error"},
		{errs.New("private", trans.Status(trans.Code(99))), codes.Internal, "Internal Server Error"},
		// errs.Code is the application's business code, not a gRPC status.
		{errs.New("private", errs.Code.Attr("NOT_FOUND"), errs.Public.Attr("no such item")), codes.Internal, "no such item"},
		{errs.New("private", errs.Code.Attr("USER_NOT_FOUND"), trans.Status(trans.NotFound)), codes.NotFound, "Not Found"},
	} {
		st := status.Convert(Public(tc.err))
		if st.Code() != tc.code || st.Message() != tc.message {
			t.Errorf("%v: %v", tc.err, st)
		}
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
	// A failed Serve leaves the endpoint unstarted, so Start may retry.
	if addr := ep.Addr(); addr != nil {
		t.Fatalf("address %v after a failed start", addr)
	}
	if err := ep.Start(t.Context()); !errors.Is(err, g.ErrServerStopped) {
		t.Fatalf("retry: %v", err)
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

// BenchmarkNativeHealthCheck measures the unary RPC without a browser gateway.
func BenchmarkNativeHealthCheck(b *testing.B) {
	endpoint := NewEndpoint("127.0.0.1:0", Options{})
	b.Cleanup(func() { _ = endpoint.Close() })
	if err := endpoint.Start(b.Context()); err != nil {
		b.Fatal(err)
	}
	endpoint.SetReady(true)
	conn, err := Dial(endpoint.Addr().String(), ClientOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = conn.Close() })
	client := healthpb.NewHealthClient(conn)
	req := new(healthpb.HealthCheckRequest)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := client.Check(b.Context(), req); err != nil {
			b.Fatal(err)
		}
	}
}

func TestClaimMount(t *testing.T) {
	first, second := NewEndpoint("127.0.0.1:0", Options{}), NewEndpoint("127.0.0.1:0", Options{})
	t.Cleanup(func() { _ = first.Close(); _ = second.Close() })
	if !first.ClaimMount() || first.ClaimMount() || !second.ClaimMount() {
		t.Fatal("each endpoint allows exactly one claim")
	}
}
