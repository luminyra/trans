<img align="right" src="https://images.luminyra.dev/luminyra/github/trans/logo.webp?v=1" alt="A four-way splitter with a brass turntable at its center." width="96" height="96">

# trans

trans serves your gRPC services to browsers. Annotate a Protobuf contract once, generate the bindings, and the same implementation answers native gRPC, HTTP/JSON, Server-Sent Events and WebSocket calls.

- **Try it locally.** Run the [health example](#try-the-health-example) from a source checkout with Go 1.27 or later.
- **One registration per service.** A generated `Register<Service>Trans` call installs the gRPC service and all of its browser routes together, or nothing at all when a route conflicts.
- **In-process calls.** Browser requests can call the implementation directly, without a loopback socket or protobuf encoding, while keeping gRPC semantics for metadata, deadlines and errors.
- **Every RPC shape.** Unary and client-streaming RPCs take JSON or raw `google.api.HttpBody` uploads, server streams answer as newline-delimited JSON, SSE or raw downloads, and bidirectional streams run over WebSocket with ProtoJSON text or binary Protobuf.
- **HTTP defaults.** Request bodies have a 4 MiB limit. The gateway forwards a small set of headers and returns RFC 9457 problem details on errors. Set `Options.UnaryTimeout` to give unary calls a server-side deadline.
- **Graceful shutdown.** The gateway, the SSE and WebSocket servers and the native endpoint each drain their own work.

| Module | Contents |
| --- | --- |
| `github.com/luminyra/trans` | Gateway, HTTP/JSON transcoding, the gRPC `Endpoint` and path templates (`route`). Depends on gRPC and Protobuf, not on OpenTelemetry |
| `github.com/luminyra/trans/sse` | Server-Sent Events over `net/http`. Standard library only |
| `github.com/luminyra/trans/ws` | WebSocket upgrades and sessions, built on gorilla/websocket |
| `github.com/luminyra/trans/proto` | The `trans.v1` annotations and the `protoc-gen-go-trans` generator |

<p align="center">
  <img src="https://images.luminyra.dev/luminyra/github/trans/cover.webp?v=1" alt="A hand-drawn four-way splitter on paper, with a brass turntable on a blue base and two colored blocks." width="640">
</p>

## Contents

- [When to use it](#when-to-use-it) · [Try the health example](#try-the-health-example) · [Getting started](#getting-started)
- [Common tasks](#common-tasks) · [Without Protobuf](#without-protobuf) · [How it works](#how-it-works) · [Performance](#performance) · [API at a glance](#api-at-a-glance)

## When to use it

Use trans when a Go service already speaks gRPC and browsers need to call it too, including streams, without writing a second HTTP layer by hand.

Without a Protobuf contract, the gateway does not apply, but the `sse` and `ws` modules serve event streams and WebSocket sessions from any `net/http` handler; see [Without Protobuf](#without-protobuf).

If you only need unary HTTP/JSON and want a separate proxy process, [grpc-gateway](https://github.com/grpc-ecosystem/grpc-gateway) is the established choice. If you can change the client protocol, [Connect](https://connectrpc.com) lets browsers speak a gRPC-compatible protocol directly.

## Try the health example

From the repository root, run the [health service](examples/health/main.go). It registers one gRPC method, makes two HTTP requests against a temporary local server, prints the results and shuts down.

```sh
go run ./examples/health
```

```text
GET /v1/health/orders.v1.OrderService -> 200 {"status":"SERVING"}
GET /v1/health/missing -> 404 {"title":"Not Found","status":404,"detail":"unknown service","code":"NOT_FOUND"}
```

The handler binds `{service}` to the Protobuf request. The service reports `orders.v1.OrderService` as healthy and returns gRPC `NOT_FOUND` for the unregistered name `missing`. See the [executable registration example](example_test.go) for the same flow in an HTTP handler test.

For the HTTP binding and streaming guides, see the [trans documentation](https://luminyra.dev/en/docs/trans/).

To send your own HTTP request and find it in Jaeger by its log `trace_id`, run the [Docker Compose example](examples/observability/jaeger/README.md). It starts an HTTP gateway and a separate gRPC backend and shows all three spans in one trace.

## Getting started

In your Go module, install the runtime and the generator:

```sh
go get github.com/luminyra/trans
go install github.com/luminyra/trans/proto/cmd/protoc-gen-go-trans@latest
```

Put the Go binary directory (`go env GOBIN`, or `$(go env GOPATH)/bin` when `GOBIN` is empty) on your `PATH` so Buf can find `protoc-gen-go-trans`.

### 1. Annotate the contract

In a module named `example.com/shop`, save this three-RPC contract as `orders/v1/orders.proto`. It queries a single order, lists orders as a stream, and creates orders over a WebSocket session. If your module has a different path, update `go_package` to match it. Each method option declares a browser entry point. An RPC without one is served over native gRPC only.

```proto
syntax = "proto3";

package orders.v1;

import "google/api/annotations.proto";
import "trans/v1/binding.proto";

option go_package = "example.com/shop/gen/go/orders/v1;ordersv1";

service OrderService {
  rpc GetOrder(GetOrderRequest) returns (Order) {
    option (google.api.http) = {get: "/v1/orders/{id}"};
  }

  rpc ListOrders(ListOrdersRequest) returns (stream Order) {
    option (google.api.http) = {get: "/v1/orders"};
    option (trans.v1.sse) = {
      path: "/v1/orders:events"
      id_field: "id"
      resume_field: "after"
    };
  }

  rpc OrderSession(stream CreateOrderRequest) returns (stream Order) {
    option (trans.v1.ws) = {path: "/v1/orders:session"};
  }
}

message GetOrderRequest {
  string id = 1;
}

message ListOrdersRequest {
  string after = 1;
}

message Order {
  string id = 1;
  string sku = 2;
  string customer = 3;
  int32 quantity = 4;
  string status = 5;
}

message CreateOrderRequest {
  string sku = 1;
  string customer = 2;
  int32 quantity = 3;
}
```

The [full service contract](https://github.com/luminyra/srv/blob/main/examples/service/orders/v1/orders.proto) also supports client-streaming batch creation, raw shipment label uploads, and CSV downloads.

| Entry point | Annotation |
| --- | --- |
| HTTP/JSON | `google.api.http` on a unary, server-streaming or client-streaming RPC: method, path template, optional `body` and `response_body`. A client stream needs a `body` |
| SSE | `trans.v1.sse` on a server-streaming RPC: a GET path that may bind scalar fields, plus optional `id_field` and `resume_field`. It may sit next to `google.api.http` on the same RPC |
| WebSocket | `trans.v1.ws` on a bidirectional RPC: a static GET path; each message carries one ProtoJSON or binary Protobuf message |

The SSE and WebSocket options live in [`trans/v1/binding.proto`](proto/trans/v1/binding.proto). With Buf, copy that file under `trans/v1/` inside your Protobuf module, keeping the import path shown above. For `google.api.http`, add `buf.build/googleapis/googleapis` to the `deps` in your `buf.yaml` and run `buf dep update`. With `protoc`, add the checkout's `proto/` and the Google APIs proto directory to the include path.

> **Extension numbers.** `trans.v1.sse` and `trans.v1.ws` use the provisional field numbers 55281 and 55282 until the [Protobuf Global Extension Registry](https://github.com/protocolbuffers/protobuf/blob/main/docs/options.md) assigns permanent ones. The change will be listed in the changelog and only requires regenerating your code; the annotation names stay the same.

### 2. Generate the bindings

Add the generator next to `protoc-gen-go` and `protoc-gen-go-grpc` in `buf.gen.yaml`:

```yaml
version: v2
plugins:
  - local: [go, run, google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12]
    out: gen/go
    opt: paths=source_relative
  - local: [go, run, google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1]
    out: gen/go
    opt: paths=source_relative
  - local: protoc-gen-go-trans
    out: gen/go
    opt: paths=source_relative
    strategy: all
```

Generate the code and resolve its Go imports, including the annotation packages:

```sh
buf generate --path orders/v1/orders.proto
go mod tidy
```

The file `gen/go/orders/v1/orders_trans.pb.go` contains `RegisterOrderServiceTrans`. Import `example.com/shop/gen/go/orders/v1` as `ordersv1` to register your implementation.

### 3. Register and serve

The example contract uses both streaming adapters. Add them to the application with `go get github.com/luminyra/trans/sse github.com/luminyra/trans/ws`. Here `impl` is your implementation of the generated `ordersv1.OrderServiceServer` interface.

```go
endpoint := trans.NewEndpoint(":9090", trans.Options{
	SSE:       &sse.Server{},
	WebSocket: &ws.Server{},
})
gw := endpoint.Gateway()
if err := ordersv1.RegisterOrderServiceTrans(gw, impl); err != nil {
	return err
}
web := &http.Server{Addr: ":8080", Handler: gw, ReadHeaderTimeout: 5 * time.Second}

endpoint.SetReady(true) // the endpoint starts NOT_SERVING
if err := endpoint.Start(ctx); err != nil {
	return err
}
go web.ListenAndServe()
<-ctx.Done() // for example from signal.NotifyContext

shutdown, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
defer cancel()
endpoint.SetReady(false)
return errors.Join(gw.Shutdown(shutdown), web.Shutdown(shutdown), endpoint.Shutdown(shutdown))
```

`endpoint.Gateway()` shares the endpoint's `Options`: the endpoint installs its interceptors and stats handlers on the native server, and the gateway applies them to browser calls, which reach the implementation in-process. Register every service before the servers start. `Register` checks for duplicate services, missing streaming servers and conflicting routes, and installs nothing when a check fails, so services registered earlier keep working.

Once registration succeeds, call `endpoint.SetReady(true)` when the application is ready (the endpoint starts `NOT_SERVING`), and `endpoint.Start(ctx)` opens the native gRPC listener; `endpoint.Addr()` reports its address. Serve the gateway on the HTTP port, and shut down in the order shown: the gateway drains browser streams before the HTTP server stops, then the endpoint stops gRPC. [luminyra/srv](https://github.com/luminyra/srv) runs this lifecycle for you. The [health example](examples/health/main.go) demonstrates the browser path without a code-generation step.

## Common tasks

### Call a server in another process

Set `Options.Conn` to a `*grpc.ClientConn`. Browser bindings then call through that connection instead of in-process, and the remote server's options apply as usual. A gateway that only fronts a remote server needs no gRPC server of its own: create it with `trans.NewGateway(nil, opts)` and register services without `Install`.

### Share interceptors and telemetry

Put interceptors and stats handlers, such as `otelgrpc.NewServerHandler()`, in `Options.UnaryInterceptors`, `StreamInterceptors` and `StatsHandlers`. `NewEndpoint` installs them on the native server, and in-process calls run them too, so both paths are handled and observed alike. Other server options, such as credentials or message size limits, go after `opts` in `NewEndpoint` and do not apply in-process. With a server created another way, install them with `opts.ServerOptions()`, which also adds the error filtering and panic recovery that `NewEndpoint` and in-process calls apply, and create the gateway with `trans.NewGateway(server, opts)`.

To correlate browser requests, native gRPC calls and application logs, configure
an OpenTelemetry tracer provider, wrap the gateway in HTTP instrumentation and
set `Options.Propagate` (see [Forward request headers](#forward-request-headers)).
Use the server stats handler for both gRPC paths. The [observability example](examples/observability)
shows the complete setup with `obs` and `obs/telemetry`.

### Declare bindings by hand

The generated `Register<Service>Trans` is a thin call to `Gateway.Register`, so you can also write it yourself, for example without Buf or for a service you do not own:

```go
client := ordersv1.NewOrderServiceClient(gw.Conn())
err := gw.Register(trans.Service{
	Name:    "orders.v1.OrderService",
	Install: func(s grpc.ServiceRegistrar) { ordersv1.RegisterOrderServiceServer(s, impl) },
	Bindings: []trans.Binding{
		trans.Unary("GET /v1/orders/{id}", client.GetOrder),
		trans.ServerStream("GET /v1/orders", client.ListOrders),
		trans.SSE("GET /v1/orders:events", client.ListOrders, (*ordersv1.Order).GetId, trans.Resume("after")),
		trans.WebSocket("GET /v1/orders:session", client.OrderSession),
	},
})
```

Every binding takes the HTTP method and path template like `http.ServeMux`; `SSE` and `WebSocket` accept only `GET`. `trans.Body` and `trans.ResponseBody` correspond to `body` and `response_body` in `google.api.http`. `SSE` takes an optional event ID getter (or `nil`) and the `trans.Resume` option for `resume_field`.

### Response conventions

Use the Protobuf response type for a successful RPC. HTTP bindings serialize
that message as JSON, or a selected field when `response_body` is configured.
Define collection fields and pagination on the response message. An endpoint
that returns a single resource can expose the resource directly. Keep
application-wide JSON wrappers at the HTTP boundary of products that use them.

Use a canonical gRPC status for failures. A handler can return
`status.Error` for a client-safe error, or an `errs` error with
`trans.Status(codes.NotFound)` for the canonical code and `errs.Public` for
its public message. trans does not read `errs.Code`, which stays your
application's own business code. Keep diagnostic attributes
and unsafe error text in server logs. Use a machine-readable code for client
branches and a public message for display.

| Failure | gRPC status | Default HTTP status |
| --- | --- | --- |
| Invalid input | `INVALID_ARGUMENT` | 400 |
| Missing credentials | `UNAUTHENTICATED` | 401 |
| Insufficient permissions | `PERMISSION_DENIED` | 403 |
| Resource missing | `NOT_FOUND` | 404 |
| Resource already exists | `ALREADY_EXISTS` | 409 |
| Resource or quota exhausted | `RESOURCE_EXHAUSTED` | 429 |
| Service temporarily unavailable | `UNAVAILABLE` | 503 |

Before HTTP headers are sent, the default error response uses the mapped
HTTP status and [Problem Details](https://www.rfc-editor.org/rfc/rfc9457.html).
The JSON body includes `title`, `status`, `detail` and the canonical `code`
extension. Typed details on a public gRPC status are also available as
ProtoJSON in `details`. Once a stream has sent its headers, follow its
protocol's error behavior. For example, NDJSON can send a final error line,
and an established WebSocket can end with a close frame.

For an existing product with a custom error shape such as `{code, message}`,
use `Options.ErrorBody` and preserve the mapped HTTP status. A custom success
shape such as `{data, meta}` belongs to that product's HTTP response contract.

### Return errors to browsers

What a browser sees depends on the error the service returns:

| The service returns | The browser receives |
| --- | --- |
| `status.Error(codes.NotFound, "order 42 not found")` | 404 with that message |
| A [`luminyra/errs`](https://github.com/luminyra/errs) error with `trans.Status` and `errs.Public` | The matching status with the public message |
| An ordinary internal error, such as `errors.New("database offline")` | 500 with a generic message. Log the cause in your service or interceptor if you need it for diagnosis. |

`trans.PublicError` applies these rules in `Endpoint` and in-process calls. When `Options.Conn` reaches a server that is not a trans `Endpoint`, the gateway cannot tell which messages are safe, so browsers get each status code with a generic message.

By default the body is RFC 9457 problem details, such as `{"title":"Not Found","status":404,"detail":"order 42 not found","code":"NOT_FOUND"}`. To use your own format, set `Options.ErrorBody` and return the body; the gateway encodes it as JSON. It covers every error before the response starts: routing, binding, unary RPCs, SSE before the first event and rejected WebSocket handshakes.

```go
type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	TraceID string `json:"trace_id,omitempty"`
}

opts.ErrorBody = func(r *http.Request, e *trans.Error) any {
	body := apiError{Code: e.Code, Message: e.Message}
	if sc := trace.SpanContextFromContext(r.Context()); sc.IsValid() {
		body.TraceID = sc.TraceID().String()
	}
	return body
}
```

The example imports `go.opentelemetry.io/otel/trace` and includes the ID only
when HTTP instrumentation has provided a valid span context.
`e.Code` is the gRPC code name, such as `NOT_FOUND`, and `e.Message` the public message; `e.GRPCStatus()` gives the details. `e.Status` starts with the mapped HTTP status and can be overridden for an existing client contract. Return `nil` to keep problem details.

Handlers and middleware around the gateway, such as authentication, can answer in the same format with `gw.WriteError(w, r, err)`.

### Share a business error reason

Use `trans.Reason(domain, name)` as an attribute on an `errs.New` or
`errs.Wrap` error. Keep the canonical gRPC code and the public message in
their own attributes:

```go
var reasonOrderNotFound = trans.Reason("orders.example.com", "ORDER_NOT_FOUND")

func lookup(id string) error {
	return errs.New("lookup returned no rows",
		trans.Status(codes.NotFound),
		errs.Public.Attr("order not found"),
		reasonOrderNotFound,
	)
}
```

The native RPC returns `NOT_FOUND` with a `google.rpc.ErrorInfo` containing
that domain and reason. The gateway returns HTTP 404 and sets the Problem
Details `type` to `https://orders.example.com/problems/order-not-found`.
The URI comes from the domain and the lowercase, hyphenated reason. Keep
both identifiers stable when changing the display message. The gateway
also exposes public gRPC details in the HTTP `details` array.

Use a lowercase DNS name with at least two labels and no trailing dot for
the domain. Use an uppercase snake case name of 3 to 63 characters for the
reason. `Reason` panics on an invalid pair, so declare reasons as
package-level variables and a typo fails at startup. An existing public gRPC
`ErrorInfo` takes precedence over the attribute. When the gateway omits
`type`, the default problem type is `about:blank`.

### Bind requests

HTTP and SSE bindings share one set of rules. Each path segment matches a proto field name first, then its JSON name, so `options.java_package` and `options.javaPackage` are the same field.

- Path values win over query values: `/v1/orders/42?id=99` sends `id=42`.
- The query may set nested scalars, repeated scalars (`?tags=a&tags=b`) and map entries (`labels[env]=prod`). Unknown parameters are ignored.
- HTTP 400 is returned for an invalid value, a non-repeated field or map key set twice, the same field set by both names, a message set together with its own fields, or two members of one oneof.
- `body: "*"` fills the request from the body and path; `body: "field"` decodes only that field and lets the query fill the rest. `response_body` selects a nested response field.

### Stream over plain HTTP

A server-streaming RPC bound with `google.api.http` answers `application/x-ndjson`: one line per message, each `{"result": <message>}`, flushed as it is sent, so `fetch` and `curl -N` can read it without `EventSource`. The gateway waits for the first message, so an error before it is still an HTTP error. An error after that ends the stream with a last line `{"error": <body>}`, where the body is the same problem details or `Options.ErrorBody` body as an HTTP error.

A client-streaming RPC reads its request body as newline-delimited JSON (`application/x-ndjson` or `application/jsonl`), one message per line, or as one message with `application/json`, and answers once the RPC returns. Path and query values are set on every message, and `Options.MaxRequestBytes` limits each message instead of the whole body, so uploads can be as long as the RPC accepts. `http.Server.ReadTimeout` still bounds the whole request, so servers that accept long uploads should set `ReadHeaderTimeout` instead.

Each write of a streaming response must finish within 10 seconds, and `http.Server.WriteTimeout` does not end the stream.

With the [full order service](https://github.com/luminyra/srv/tree/main/examples/service) running locally, create two pending orders in one upload.

```sh
printf '%s\n' '{"sku":"SKU-TEA","customer":"alice","quantity":2}' \
  '{"sku":"SKU-MUG","customer":"bob","quantity":1}' |
  curl -fsS -H 'Content-Type: application/x-ndjson' --data-binary @- \
    http://127.0.0.1:8080/v1/orders:batchCreate
```

The response is `{"count":2}`.

### Send and receive raw bodies

When the request, or the field that `body` selects, is a [`google.api.HttpBody`](https://github.com/googleapis/googleapis/blob/master/google/api/httpbody.proto), the HTTP body is passed through as `data` with its `Content-Type` in `content_type` instead of being decoded as JSON. When the response, or the field that `response_body` selects, is an `HttpBody`, its data is the response body and its `content_type` the `Content-Type`, `application/octet-stream` when empty.

Streams work the same way: a client-streaming RPC receives an upload in 64 KiB `HttpBody` messages, and a server-streaming RPC that returns `HttpBody` writes each message's data to the response as it arrives, for downloads of any size. The first message sets the `Content-Type`; an error after it aborts the connection, so the client sees a truncated download instead of a complete one.

Raw uploads may use any media type except the three that HTML forms send cross-site without a preflight (`application/x-www-form-urlencoded`, `multipart/form-data` and `text/plain`), and must not omit `Content-Type`.

The full order service accepts up to 1 MiB per shipment label at
`POST /v1/shipments:uploadLabel`. It retains the latest file in memory and
returns its media type and byte count in `contentType` and `sizeBytes`. `GET /v1/orders:export` streams
CSV with the header `id,customer,sku,quantity,status`.

### Send binary Protobuf over WebSocket

A WebSocket client that offers the `protobuf` subprotocol (`trans.ProtobufSubprotocol`) exchanges each message as one binary frame in the Protobuf wire format, which is smaller and faster to parse than ProtoJSON. Other clients keep ProtoJSON text frames. In both modes an empty text frame half-closes the request stream, and a frame of the other kind closes the session with 1003.

```js
// Order and CreateOrderRequest are generated Protobuf codecs.
const socket = new WebSocket("ws://127.0.0.1:8080/v1/orders:session", ["protobuf"]);
socket.binaryType = "arraybuffer";
socket.onmessage = (e) => console.log(Order.decode(new Uint8Array(e.data)));
socket.onopen = () => {
  socket.send(CreateOrderRequest.encode({ sku: "SKU-TEA", customer: "alice", quantity: 2 }).finish());
  socket.send(""); // Half-close.
};
```

### Resume an event stream

With `id_field`, each SSE event carries that response field as its ID. With `resume_field`, the browser's `Last-Event-ID` is written into the request so the service can replay what was missed.

### Forward request headers

`Authorization`, `traceparent` and `tracestate` become gRPC metadata. To
continue the RPC from the span that HTTP instrumentation started, rather than
from the incoming `traceparent`, set `Options.Propagate` and inject with the
propagator your HTTP instrumentation uses. trans itself does not depend on
OpenTelemetry; `trans.MetadataCarrier` has the methods of its
`propagation.TextMapCarrier`. With `obs/telemetry`:

```go
opts.Propagate = func(ctx context.Context, md trans.MetadataCarrier) {
	ins.Propagator().Inject(ctx, md)
}
```

Use `otel.GetTextMapPropagator()` instead only if your application sets the
global propagator; by default it is a no-op and nothing is injected.

When the propagator writes nothing, for example without a valid span, the
incoming trace headers are forwarded. Add other headers, such as `baggage`,
explicitly with `Options.ForwardHeaders`. `Register` rejects `grpc-` names, `-bin`
suffixes and connection-level headers such as `Cookie` and `Host`.

### Limit requests

`Options.MaxRequestBytes` defaults to 4 MiB. It caps the request body for unary and server-streaming bindings, including raw bodies, and each JSON message in a client-streaming upload. Exceeding the limit returns HTTP 413. A raw client-streaming upload is read in chunks of up to 64 KiB with no total size limit. `Options.UnaryTimeout` bounds each unary call. A `Grpc-Timeout` request header can shorten that deadline, and an expired call answers 504.

### Shut down

Mark the service not ready, then call `gw.Shutdown(ctx)`: new requests get 503 with `Connection: close`, the SSE and WebSocket servers drain, HTTP server streams end with `UNAVAILABLE`, and other requests in progress finish. Then stop the HTTP server, the endpoint and shared connections. `Gateway`, `Endpoint`, `sse.Server` and `ws.Server` all implement `Shutdown(context.Context) error`.

## Without Protobuf

The gateway binds Protobuf messages to HTTP, so it needs a contract. The streaming servers do not: `sse.Server` sends `[]byte` events and `ws.Server` bridges text or binary messages to any value with `Send`, `Recv` and `CloseSend`. Neither depends on gRPC or Protobuf, and both work with `http.ServeMux` or any other router. You handle routing, request parsing and JSON yourself.

```sh
go get github.com/luminyra/trans/sse
go get github.com/luminyra/trans/ws
```

### Server-Sent Events

```go
events := &sse.Server{}
mux.HandleFunc("GET /v1/orders/{id}/events", func(w http.ResponseWriter, r *http.Request) {
	events.Serve(w, r, func(ctx context.Context, emit sse.Emitter) error {
		for update := range orders.Watch(ctx, r.PathValue("id")) {
			if err := emit(update.ID, update.JSON); err != nil {
				return err
			}
		}
		return ctx.Err()
	}, nil)
})
```

`Serve` waits up to 250 ms for the first event before committing the response, so an error returned early still reaches the client as an HTTP error: pass an `onError` function to write it, or `nil` for problem details. A subscription rejected during shutdown reaches `onError` as an error with an `HTTPStatus()` method. After that, `Serve` sends heartbeat comments while the stream is idle and cancels `ctx` when the client goes away. The [example](sse/example_test.go) runs a complete stream.

### WebSocket

```go
sessions := &ws.Server{}
mux.HandleFunc("GET /v1/orders:status", func(w http.ResponseWriter, r *http.Request) {
	sessions.Serve(w, r, func(ctx context.Context) (ws.Stream, error) {
		return orders.StatusStream(ctx) // Send([]byte) error, Recv() ([]byte, error), CloseSend() error
	}, nil)
})
```

Each text message from the browser goes to `Send`; each value from `Recv` goes back as a text message until `Recv` returns an error. An empty message calls `CloseSend`, and a `Send` error wrapping `ws.ErrInvalidMessage` closes the session with 1007. Cross-origin upgrades are rejected unless `ws.Server.CheckOrigin` allows them, and idle sessions are kept open with pings. A rejected handshake goes to the last argument, `onError`, with an error whose `HTTPStatus()` method gives the status; `nil` writes problem details.

Shut both down with `Shutdown(ctx)` before stopping the HTTP server. To
correlate logs with traces on these routes, wrap the router with
`obs/telemetry` HTTP instrumentation and log with the request context.

## How it works

<p align="center">
  <a href="https://images.luminyra.dev/luminyra/github/trans/demo-v2.webp?v=2"><img src="https://images.luminyra.dev/luminyra/github/trans/demo-v2.webp?v=2" alt="HTTP/JSON, SSE and WebSocket requests reach one service through the in-process gateway. Native gRPC clients reach the same implementation through grpc.Server." width="760"></a>
</p>

- **Errors.** Errors before the response starts use `application/problem+json` with `X-Content-Type-Options: nosniff`, for example `{"title":"Not Found","status":404,"detail":"order 42 not found","code":"NOT_FOUND"}`. See [Return errors to browsers](#return-errors-to-browsers) for which messages are shown.
- **Media types.** A request with a JSON body must send `Content-Type: application/json` or another `+json` type, and a client stream may also send `application/x-ndjson` or `application/jsonl`; anything else, including no `Content-Type`, gets HTTP 415. Raw `HttpBody` uploads reject the form media types instead.
- **Cross-origin requests.** Before routing, the gateway runs `http.CrossOriginProtection` and answers 403 to a cross-origin browser request with an unsafe method, so forms and `no-cors` requests from other sites do not reach the RPC, even one without a body. Set `Options.CrossOrigin` to trust other origins, or `Options.AllowCrossOrigin` when every request carries a bearer token instead of cookies.
- **Panics.** `NewEndpoint`, `Options.ServerOptions` and in-process calls recover a panicking handler, fail only that RPC with `INTERNAL`, and log the panic and stack with `slog.Default()`.
- **JSON.** HTTP, SSE and WebSocket use the same ProtoJSON options: responses include fields with default values, requests ignore unknown fields.
- **SSE.** A stream waits up to 250 ms (`sse.Server.InitialResponseDelay`) for the first event or an error before committing the response, and sends a `:` heartbeat after 15 s of silence (`HeartbeatInterval`). Errors after the stream starts end it.
- **WebSocket.** The server pings every 30 s (`ws.Server.PingInterval`) so proxies keep idle sessions open, and closes with 1001 a session that sends neither a message nor a pong for twice that time (`ReadTimeout`). When the inbound queue is full, reading pauses for up to 250 ms (`ws.Server.QueueWait`) before closing with 1013. A `Stream` that implements `ws.BinaryStream` (a `Binary() bool` method returning true) exchanges binary messages, and a `Send` error that implements `ws.CloseCoder` with code 1007 closes the session with 1007. An empty text message half-closes the upstream with `CloseSend`; the connection closes with 1000 once the RPC returns.
- **Your responsibilities.** The application owns listeners, authentication and authorization. Unary calls pass through unary interceptors, streams through stream interceptors. Browsers' `EventSource` and `WebSocket` cannot set headers, so authenticate them with cookies or similar at the HTTP entry.

## Performance

Measured with the benchmarks in this repository (`make bench`; Go 1.27, darwin/arm64, Apple M4). Run them on your hardware for numbers that matter to you.

| Setup | Time | Allocations |
| --- | --- | --- |
| Health check through the gateway, in-process | 0.69 µs | 37 |
| … through a loopback gRPC connection | 35 µs | — |
| Unary GET with five query parameters, upstream stubbed | 5.6 µs | 75 |
| … behind 500 routes that share its `/v1` prefix | 5.8 µs | 75 |
| Route miss among 500 routes | 0.41 µs | 9 |
| SSE event from an in-process stream, ProtoJSON included | 0.67 µs | 4 |
| WebSocket echo round trip over loopback, 64 bytes | 17 µs | 5 |

Routes are indexed by their literal path prefix, so a request only tries the routes that share its prefix, and each binding resolves its body, path and resume fields once at registration.

## API at a glance

| Task | API |
| --- | --- |
| Register services | `Endpoint.Gateway`, `NewGateway`, `Gateway.Register`, `Service`, `Options` |
| Declare bindings | `Unary`, `ServerStream`, `ClientStream`, `Body`, `ResponseBody`, `SSE`, `Resume`, `WebSocket`, `ProtobufSubprotocol`, `Binding` |
| Streaming servers | `SSEServer`, `WebSocketServer`, `sse.Server`, `ws.Server` |
| Serve native gRPC | `NewEndpoint`, `Endpoint.Start`, `Endpoint.Wait`, `Endpoint.Addr`, `Endpoint.SetReady`, `Endpoint.Server`, `Options.ServerOptions` |
| Call a remote server | `Options.Conn`, `NewGateway(nil, opts)` |
| Errors | `Status`, `Reason`, `Options.ErrorBody`, `Error`, `Gateway.WriteError`, `PublicError`, `ws.ErrInvalidMessage` |
| Headers and tracing | `Options.ForwardHeaders`, `Options.Propagate`, `MetadataCarrier` |
| Browser security | `Options.CrossOrigin`, `Options.AllowCrossOrigin`, `Options.MaxRequestBytes` |
| WebSocket streams | `ws.Stream`, `ws.BinaryStream`, `ws.CloseCoder` |
| Shut down | `Gateway.Shutdown`, `Endpoint.Shutdown`, `Endpoint.Close`, `sse.Server.Shutdown`, `ws.Server.Shutdown` |

Run `go doc -all .` in the checkout for the full gateway API, `go doc -all` in `sse` or `ws` for the streaming servers, and `make examples` for the executable examples.

## Versioning

trans follows [semantic versioning](https://semver.org). The four modules are versioned independently: the root module is tagged `vX.Y.Z`, the others `sse/vX.Y.Z`, `ws/vX.Y.Z` and `proto/vX.Y.Z`. Until v1.0.0, a minor release may change the API; every change is listed in the [changelog](CHANGELOG.md). It supports the two most recent Go releases, starting with Go 1.27.

## Contributing

Questions, bug reports and pull requests are welcome. See the [contributing guide](https://github.com/luminyra/.github/blob/main/CONTRIBUTING.md), and report security issues as described in the [security policy](https://github.com/luminyra/.github/blob/main/SECURITY.md). `make check` runs the same checks as CI and needs the [Buf CLI](https://buf.build/docs/cli/installation/).

trans was inspired by [grpc-gateway](https://github.com/grpc-ecosystem/grpc-gateway). It is released under the [MIT License](LICENSE).
