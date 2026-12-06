// Command jaeger runs either the HTTP gateway or its gRPC backend.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/luminyra/obs/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

const shutdownTimeout = 5 * time.Second

func main() {
	if len(os.Args) != 2 || (os.Args[1] != "gateway" && os.Args[1] != "backend") {
		fmt.Fprintln(os.Stderr, "usage: demo gateway|backend")
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1])
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, role string) (err error) {
	exporter, err := otlptracegrpc.New(ctx)
	if err != nil {
		return fmt.Errorf("create OTLP exporter: %w", err)
	}
	service := "demo-" + role
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", service))),
		sdktrace.WithBatcher(exporter, sdktrace.WithBatchTimeout(250*time.Millisecond)),
	)
	defer func() {
		shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer cancel()
		err = errors.Join(err, provider.Shutdown(shutdown))
	}()

	ins := telemetry.New(telemetry.WithTracerProvider(provider))
	logger := slog.New(telemetry.LogMiddleware()(slog.NewJSONHandler(os.Stdout, nil))).With("service.name", service)
	if role == "backend" {
		return backend(ctx, ins, logger)
	}
	return gateway(ctx, ins, logger)
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
