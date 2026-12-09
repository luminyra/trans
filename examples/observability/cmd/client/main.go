package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/luminyra/obs/telemetry"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func main() { os.Exit(command("127.0.0.1:9090")) }

func command(target string) int {
	if err := check(target); err != nil {
		log.Print(err)
		return 1
	}
	return 0
}

func check(target string) error {
	tp := sdktrace.NewTracerProvider()
	defer tp.Shutdown(context.Background())
	ins := telemetry.New(telemetry.WithTracerProvider(tp))
	conn, err := grpc.NewClient(target, ins.GRPCDialOption(), grpc.WithTransportCredentials(insecure.NewCredentials()))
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
