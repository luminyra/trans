# Follow an HTTP request from a log to Jaeger

This example starts three containers. A `trans` HTTP gateway calls a health service over a gRPC connection. Both Go services write JSON logs through `obs` and export spans to Jaeger over OTLP/gRPC.

## Start the services

From the root of the `trans` repository, run the following commands. Docker Compose builds the Go binary in a container.

```sh
cd examples/observability/jaeger
docker compose up -d --build
```

## Send a request and find its trace

```sh
curl -fsS --retry 5 --retry-connrefused -w '\n' http://127.0.0.1:8080/v1/health/orders.v1.OrderService
docker compose logs --tail=5 --no-log-prefix backend
```

The response is `{"status":"SERVING"}`. In the backend log entry with `"msg":"health check"`, copy the 32-character `trace_id`. Open [Jaeger](http://127.0.0.1:16686/), paste the ID into the Trace ID box and press Enter. You can also open `http://127.0.0.1:16686/trace/<trace_id>` with that ID. Spans are exported in batches, so refresh after a moment if the trace is still arriving.

```text
demo-gateway   HTTP server   GET /v1/health/{service}
└─ demo-gateway   gRPC client   grpc.health.v1.Health/Check
   └─ demo-backend   gRPC server   grpc.health.v1.Health/Check
```

The backend log's `span_id` identifies the last span. Run `docker compose logs --tail=5 --no-log-prefix gateway` to find the HTTP log. Its `trace_id` matches the backend log, and its `span_id` identifies the first span. Sending the request again starts a new trace.

To trace an error, request an unknown service:

```sh
curl -i http://127.0.0.1:8080/v1/health/missing
```

The gateway returns HTTP 404 with `"code":"NOT_FOUND"`. Use the latest backend log's `trace_id` to open that request in Jaeger.

## Stop the services

```sh
docker compose down
```

Jaeger stores these traces in memory and clears them when its container stops. If the host ports are in use, start the example with `HTTP_PORT=18080 JAEGER_UI_PORT=16687 docker compose up -d --build` and use those ports in the URLs above.
