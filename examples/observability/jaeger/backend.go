package main

import (
	"context"
	"log/slog"
	"net"
	"time"

	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/trans/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/stats"
)

type healthService struct {
	*health.Server
	logger *slog.Logger
}

func (s *healthService) Check(ctx context.Context, req *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	s.logger.InfoContext(ctx, "health check", "service", req.GetService())
	return s.Server.Check(ctx, req)
}

func backend(ctx context.Context, ins *telemetry.Instruments, logger *slog.Logger) error {
	listener, err := net.Listen("tcp", envOr("GRPC_ADDR", ":9090"))
	if err != nil {
		return err
	}
	return serveBackend(ctx, ins, logger, listener)
}

func serveBackend(ctx context.Context, ins *telemetry.Instruments, logger *slog.Logger, listener net.Listener) error {
	// The backend's own errors reach the gateway already filtered, like
	// errors from an Endpoint.
	opts := rpc.Options{StatsHandlers: []stats.Handler{ins.GRPCServerHandler()}}
	server := grpc.NewServer(opts.ServerOptions()...)
	service := &healthService{Server: health.NewServer(), logger: logger}
	service.SetServingStatus("orders.v1.OrderService", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(server, service)

	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		force := time.AfterFunc(shutdownTimeout, server.Stop)
		defer force.Stop()
		server.GracefulStop()
		return <-done
	}
}
