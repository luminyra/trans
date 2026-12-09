package main

import (
	"context"
	"errors"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/trans/rest"
	"github.com/luminyra/trans/rpc"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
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

func main() {
	os.Exit(command(context.Background(), "127.0.0.1:8080", "127.0.0.1:9090"))
}

func command(ctx context.Context, httpAddr, grpcAddr string) int {
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	err := serve(ctx, httpAddr, grpcAddr)
	stop()
	if err != nil {
		log.Print(err)
		return 1
	}
	return 0
}

func serve(ctx context.Context, httpAddr, grpcAddr string) (err error) {
	tp := sdktrace.NewTracerProvider()
	ins := telemetry.New(telemetry.WithTracerProvider(tp))
	logger := slog.New(telemetry.LogMiddleware()(slog.NewJSONHandler(os.Stdout, nil)))
	opts := rest.Options{
		UnaryTimeout: 3 * time.Second,
		RPC:          rpc.Options{StatsHandlers: []stats.Handler{ins.GRPCServerHandler()}},
		// Make the HTTP span the parent of the in-process RPC span.
		Propagate: func(ctx context.Context, md rpc.MetadataCarrier) {
			ins.Propagator().Inject(ctx, md)
		},
	}
	server := grpc.NewServer(opts.RPC.ServerOptions()...)
	gw := rest.New(server, opts)

	handler, err := newHandler(gw, ins, logger)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		return err
	}
	web := &http.Server{Addr: httpAddr, Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	served := make(chan error, 2)
	go func() { served <- server.Serve(listener) }()
	go func() { served <- web.ListenAndServe() }()
	logger.Info("listening", "http", web.Addr, "grpc", listener.Addr().String())

	select {
	case err = <-served: // a server failed to start or stopped on its own
	case <-ctx.Done():
	}
	// Drain browser requests, then stop HTTP, gRPC and flush spans.
	shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if errors.Is(err, http.ErrServerClosed) {
		err = nil
	}
	err = errors.Join(err, gw.Shutdown(shutdown), web.Shutdown(shutdown))
	server.GracefulStop()
	return errors.Join(err, tp.Shutdown(shutdown))
}

// newHandler registers the health service and returns the instrumented
// HTTP handler of the application.
func newHandler(gw *rest.Gateway, ins *telemetry.Instruments, logger *slog.Logger) (http.Handler, error) {
	service := &healthService{Server: health.NewServer(), logger: logger}
	service.SetServingStatus("orders.v1.OrderService", healthpb.HealthCheckResponse_SERVING)
	client := healthpb.NewHealthClient(gw.Conn())
	err := gw.Register(rest.Service{
		Name: healthpb.Health_ServiceDesc.ServiceName,
		Install: func(r grpc.ServiceRegistrar) {
			healthpb.RegisterHealthServer(r, service)
		},
		Bindings: []rest.Binding{
			rest.Unary("GET /v1/health/{service}", client.Check),
		},
	})
	if err != nil {
		return nil, err
	}
	return ins.HTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		logger.InfoContext(r.Context(), "HTTP request", "path", r.URL.Path)
		gw.ServeHTTP(w, r)
	})), nil
}
