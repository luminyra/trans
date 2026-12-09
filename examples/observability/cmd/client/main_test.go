package main

import (
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func TestHealthCommand(t *testing.T) {
	if code := command("%"); code != 1 {
		t.Fatalf("invalid target exit code = %d", code)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	rpc := grpc.NewServer()
	defer rpc.Stop()
	service := health.NewServer()
	healthpb.RegisterHealthServer(rpc, service)
	go rpc.Serve(l)
	if code := command(l.Addr().String()); code != 1 {
		t.Fatalf("unknown service exit code = %d", code)
	}
	service.SetServingStatus("orders.v1.OrderService", healthpb.HealthCheckResponse_SERVING)
	if code := command(l.Addr().String()); code != 0 {
		t.Fatalf("healthy service exit code = %d", code)
	}
}
