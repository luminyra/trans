# Trace an HTTP or gRPC health check

The HTTP gateway on port 8080 checks the health of `orders.v1.OrderService` in-process. The same Go program accepts native gRPC calls on port 9090, creates spans with the OpenTelemetry SDK and writes JSON logs to stdout. It runs locally without a collector.

To follow a log's `trace_id` in Jaeger across a network call, run the [Docker Compose example](jaeger/README.md).

From this directory, start the server:

```sh
GOWORK=off go run .
```

In another terminal, send a request with a known upstream trace:

```sh
curl -i -H 'traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01' \
  http://127.0.0.1:8080/v1/health/orders.v1.OrderService
```

The response contains `{"status":"SERVING"}`. The two JSON log entries (`HTTP request` and `health check`) both contain `"trace_id":"4bf92f3577b34da6a3ce929d0e0e4736"`. Each has its own `span_id`. Omit the header to start a new trace at the HTTP server. The [tested example](example_test.go) uses an in-memory span recorder to check the parent-child relationship.

To call the native gRPC service, run the client from this directory:

```sh
GOWORK=off go run ./cmd/client
```

The client prints the trace ID of its local operation. Look up that value in the server's health-check log.
