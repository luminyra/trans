package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/obs/telemetry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func TestCommand(t *testing.T) {
	if code := command(t.Context(), nil); code != 2 {
		t.Fatalf("usage exit code = %d", code)
	}
	t.Setenv("GRPC_ADDR", "invalid")
	if code := command(t.Context(), []string{"backend"}); code != 1 {
		t.Fatalf("invalid address exit code = %d", code)
	}
	t.Setenv("HTTP_ADDR", "invalid")
	if code := command(t.Context(), []string{"gateway"}); code != 1 {
		t.Fatalf("invalid address exit code = %d", code)
	}
	t.Setenv("GRPC_TARGET", "%")
	if err := gateway(t.Context(), telemetry.New(), slog.Default()); err == nil {
		t.Fatal("accepted invalid gRPC target")
	}
	t.Setenv("GRPC_TARGET", "")
	t.Setenv("HTTP_ADDR", "127.0.0.1:0")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if code := command(ctx, []string{"gateway"}); code != 0 {
		t.Fatalf("shutdown exit code = %d", code)
	}
}

func TestBackendAcceptError(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	l.Close()
	if err := serveBackend(t.Context(), telemetry.New(), slog.Default(), l); err == nil {
		t.Fatal("lost listener error")
	}
}

func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

func TestGatewayAndBackend(t *testing.T) {
	const service = "orders.v1.OrderService"
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	ins := telemetry.New()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	grpcAddr := freeAddress(t)
	t.Setenv("GRPC_ADDR", grpcAddr)
	t.Setenv("GRPC_TARGET", grpcAddr)
	back, stopBack := context.WithCancel(ctx)
	defer stopBack()
	backDone := make(chan error, 1)
	go func() { backDone <- backend(back, ins, logger) }()
	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	reply, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{Service: service}, grpc.WaitForReady(true))
	if err != nil || reply.GetStatus() != healthpb.HealthCheckResponse_SERVING {
		t.Fatalf("backend: %v, %v", reply, err)
	}
	httpAddr := freeAddress(t)
	t.Setenv("HTTP_ADDR", httpAddr)
	web, stopWeb := context.WithCancel(ctx)
	defer stopWeb()
	webDone := make(chan error, 1)
	go func() { webDone <- gateway(web, ins, logger) }()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+httpAddr+"/v1/health/"+service, nil)
	if err != nil {
		t.Fatal(err)
	}
	// The listener starts on another goroutine. Stop retrying on cancellation
	// or a startup error instead of guessing when the port will be ready.
	for {
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("HTTP status %d", resp.StatusCode)
			}
			break
		}
		select {
		case err := <-webDone:
			t.Fatalf("gateway stopped: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		default:
		}
	}
	stopWeb()
	if err := <-webDone; err != nil {
		t.Fatal(err)
	}
	stopBack()
	if err := <-backDone; err != nil {
		t.Fatal(err)
	}
}

func TestInvalidExporter(t *testing.T) {
	// URL parsing decodes %25 in the host. Its resulting address is invalid
	// as a gRPC resolver target, so startup must report the exporter error.
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://collector%25bad%25:4317")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := run(ctx, "gateway")
	if err == nil || !strings.Contains(err.Error(), "create OTLP exporter") {
		t.Fatalf("exporter setup = %v", err)
	}
}
