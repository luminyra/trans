package main

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"testing"

	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/trans/rest"
	"github.com/luminyra/trans/rpc"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
)

func TestHTTPToRPCTrace(t *testing.T) {
	const upstreamID = "4bf92f3577b34da6a3ce929d0e0e4736"
	const upstreamSpan = "00f067aa0ba902b7"
	for _, tc := range []struct{ name, parent string }{
		{"new trace", ""},
		{"continue upstream trace", "00-" + upstreamID + "-" + upstreamSpan + "-01"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			defer tp.Shutdown(t.Context())
			ins := telemetry.New(telemetry.WithTracerProvider(tp))
			opts := rest.Options{
				RPC: rpc.Options{StatsHandlers: []stats.Handler{ins.GRPCServerHandler()}},
				Propagate: func(ctx context.Context, md rpc.MetadataCarrier) {
					ins.Propagator().Inject(ctx, md)
				},
			}
			server := grpc.NewServer(opts.RPC.ServerOptions()...)
			defer server.Stop()
			var logs bytes.Buffer
			logger := slog.New(telemetry.LogMiddleware()(slog.NewJSONHandler(&logs, nil)))
			handler, err := newHandler(rest.New(server, opts), ins, logger)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest("GET", "/v1/health/orders.v1.OrderService", nil)
			if tc.parent != "" {
				req.Header.Set("traceparent", tc.parent)
			}
			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, req)
			if resp.Code != 200 {
				t.Fatalf("HTTP %d: %s", resp.Code, resp.Body)
			}
			spans := recorder.Ended()
			if len(spans) != 2 {
				t.Fatalf("got %d completed spans, want an RPC and its enclosing HTTP request", len(spans))
			}
			method, web := spans[0], spans[1]
			traceID := web.SpanContext().TraceID()
			if !traceID.IsValid() || method.SpanContext().TraceID() != traceID || method.Parent().SpanID() != web.SpanContext().SpanID() {
				t.Fatalf("RPC span %v (parent %v), HTTP span %v", method.SpanContext(), method.Parent(), web.SpanContext())
			}
			if tc.parent == "" && web.Parent().IsValid() {
				t.Fatalf("new HTTP trace has a parent %v", web.Parent())
			}
			if tc.parent != "" && (traceID.String() != upstreamID || web.Parent().SpanID().String() != upstreamSpan) {
				t.Fatalf("unexpected HTTP span %v (parent %v)", web.SpanContext(), web.Parent())
			}
			records := json.NewDecoder(&logs)
			for _, span := range []sdktrace.ReadOnlySpan{web, method} {
				var record struct {
					TraceID string `json:"trace_id"`
					SpanID  string `json:"span_id"`
				}
				if err := records.Decode(&record); err != nil {
					t.Fatal(err)
				}
				if record.TraceID != traceID.String() || record.SpanID != span.SpanContext().SpanID().String() {
					t.Fatalf("log IDs %+v do not identify span %v", record, span.SpanContext())
				}
			}
		})
	}
}
