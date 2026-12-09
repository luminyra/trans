package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http/httptest"

	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/trans/rest"
	"github.com/luminyra/trans/rpc"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc/stats"
)

// Check the order service and follow the HTTP span into the in-process RPC.
func Example() {
	spans := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	defer provider.Shutdown(context.Background())
	ins := telemetry.New(telemetry.WithTracerProvider(provider))
	gw := rest.New(nil, rest.Options{
		RPC: rpc.Options{StatsHandlers: []stats.Handler{ins.GRPCServerHandler()}},
		Propagate: func(ctx context.Context, md rpc.MetadataCarrier) {
			ins.Propagator().Inject(ctx, md)
		},
	})
	handler, err := newHandler(gw, ins, slog.New(slog.DiscardHandler))
	if err != nil {
		panic(err)
	}
	req := httptest.NewRequest("GET", "/v1/health/orders.v1.OrderService", nil)
	resp := httptest.NewRecorder()
	handler.ServeHTTP(resp, req)
	fmt.Println(resp.Code, resp.Body.String())

	finished := spans.Ended() // The RPC finishes before its enclosing HTTP request.
	rpc, web := finished[0], finished[1]
	fmt.Println("same trace:", web.SpanContext().TraceID() == rpc.SpanContext().TraceID())
	fmt.Println("HTTP is RPC parent:", web.SpanContext().SpanID() == rpc.Parent().SpanID())
	// Output:
	// 200 {"status":"SERVING"}
	// same trace: true
	// HTTP is RPC parent: true
}
