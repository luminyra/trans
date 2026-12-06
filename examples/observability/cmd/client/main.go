package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/luminyra/obs/telemetry"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func main() {
	if err := check(); err != nil {
		log.Fatal(err)
	}
}

func check() error {
	tp := sdktrace.NewTracerProvider()
	defer tp.Shutdown(context.Background())
	ins := telemetry.New(telemetry.WithTracerProvider(tp))
	conn, err := grpc.NewClient("127.0.0.1:9090", ins.GRPCDialOption(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ctx, span := tp.Tracer("health-client").Start(ctx, "check OrderService health")
	defer span.End()
	response, err := healthpb.NewHealthClient(conn).Check(ctx,
		&healthpb.HealthCheckRequest{Service: "orders.v1.OrderService"})
	if err != nil {
		return err
	}
	fmt.Printf("status=%s trace_id=%s\n", response.GetStatus(), span.SpanContext().TraceID())
	return nil
}
