package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/trans/rest"
	"github.com/luminyra/trans/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func gateway(ctx context.Context, ins *telemetry.Instruments, logger *slog.Logger) error {
	conn, err := grpc.NewClient(envOr("GRPC_TARGET", "127.0.0.1:9090"),
		ins.GRPCDialOption(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.WaitForReady(true)),
	)
	if err != nil {
		return err
	}
	defer conn.Close()

	const pattern = "GET /v1/health/{service}"
	// The gateway only serves HTTP, so it has no gRPC server of its own:
	// the binding calls the remote implementation through conn.
	gw := rest.New(nil, rest.Options{
		Conn:         conn,
		UnaryTimeout: 5 * time.Second,
		// Make the HTTP span the parent of the RPC span.
		Propagate: func(ctx context.Context, md rpc.MetadataCarrier) {
			ins.Propagator().Inject(ctx, md)
		},
	})
	client := healthpb.NewHealthClient(gw.Conn())
	err = gw.Register(rest.Service{
		Name:     healthpb.Health_ServiceDesc.ServiceName,
		Bindings: []rest.Binding{rest.Unary(pattern, client.Check)},
	})
	if err != nil {
		return err
	}

	mux := http.NewServeMux()
	mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		logger.InfoContext(r.Context(), "HTTP request", "method", r.Method, "path", r.URL.Path)
		gw.ServeHTTP(w, r)
	})
	server := &http.Server{Addr: envOr("HTTP_ADDR", ":8080"), Handler: ins.HTTP(mux), ReadHeaderTimeout: 5 * time.Second}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer cancel()
		// Drain the gateway's requests before the HTTP server stops.
		err := errors.Join(gw.Shutdown(shutdown), server.Shutdown(shutdown))
		if serveErr := <-done; !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}
		return err
	}
}
