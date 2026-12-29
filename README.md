<img align="right" src="https://images.luminyra.dev/luminyra/github/trans/logo-v5.webp" alt="A junction box with three distinct sockets and an amber cable." width="96" height="96">

# trans

| Use case | Module | What it provides |
| --- | --- | --- |
| Plain HTTP | `github.com/luminyra/trans` | JSON helpers, the shared error model, rate limit, bulkhead, timeout and CORS middleware, resilient client transports and an SSRF guard for outbound requests, using the standard library, errs, veto and resil |
| Native gRPC | `github.com/luminyra/trans/rpc` | Endpoints, clients, discovery and interceptors in `rpc/mw` |
| HTTP from a Protobuf contract | `github.com/luminyra/trans/rest` | HTTP/JSON, raw bodies, HTTP streaming, SSE, WebSocket and gRPC-Web, from generated bindings or descriptors at run time |

### Plain HTTP

Register a handler on a standard `http.ServeMux`. A returned error becomes an `application/problem+json` response.

```go
missing := trans.Reason("orders.example.com", "ORDER_NOT_FOUND")
mux := http.NewServeMux()
mux.Handle("POST /orders:lookup", trans.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
	var request struct {
		ID string `json:"id"`
	}
	if err := trans.ReadJSON(r, &request); err != nil {
		return err
	}
	if request.ID != "42" {
		return errs.New("order lookup found no row", trans.Status(trans.NotFound),
			errs.Public.Attr("order not found"), missing)
	}
	return trans.WriteJSON(w, http.StatusOK, request)
}))
```

See [ExampleHandlerFunc](example_test.go) for both responses. `ReadJSON` accepts `application/json` and `+json` media types, limits the body to 4 MiB, ignores unknown members like the `rest` gateway, and rejects trailing data. A value of the wrong type, such as `{"amount":"12"}` for an `int` field, returns 400 with a `google.rpc.BadRequest` detail that names the field by its place in the body, as in `amount must be a number`, without revealing Go types. The decoder's error stays in the returned error's chain for your logs.

`HandlerFunc` logs an error that becomes a 5xx response, or that arrives after the response started, with `slog.Default` at level Error, and other errors at level Debug.

After decoding, `ReadJSON` calls `Validate() error` when the destination implements it. Return a validation error from veto to produce HTTP 400 with a `google.rpc.BadRequest` detail. An application reason adds `ErrorInfo` after `BadRequest`. An error with a `trans.Status` or a `Problem()` method keeps its own form; any other error, such as `errors.New("name is required")`, becomes 400 with the message "request is invalid" and stays in the returned error's chain. RPC endpoints treat errors from `Validate` the same way, and also keep a gRPC status.

For endpoints with a custom media type or error envelope, `(trans.JSONBody{MaxBytes: 8192, DisallowUnknownFields: true}).Decode(r.Body, &request)` reads exactly one value using `encoding/json`. It leaves validation and error mapping to the caller. Set `UseNumber` to keep numbers in interface values as `json.Number`. The default limit is 4 MiB, including trailing whitespace. When passing a decompressor, separately limit the compressed input.

### Native gRPC

Register native services on the endpoint before starting it. The endpoint publishes aggregate health after the application sets readiness.

The endpoint validates unary requests and each received stream message after user interceptors run. Both native and in-process gateway requests use the same chain. A validation error from veto reports gRPC `InvalidArgument` with the same field violations as plain HTTP.

```go
endpoint := rpc.NewEndpoint(":9090", rpc.Options{})
defer endpoint.Close()
ordersv1.RegisterOrderServiceServer(endpoint.Server(), impl)
if err := endpoint.Start(ctx); err != nil {
	return err
}
endpoint.SetReady(true)
```

### gRPC with browser bindings

Use the generated registration with the gateway. Its native endpoint and in-process browser calls share the RPC options.

```go
endpoint := rpc.NewEndpoint(":9090", rpc.Options{})
defer endpoint.Close()
gw := rest.Mount(endpoint, rest.Options{})
if err := ordersv1.RegisterOrderServiceTrans(gw, impl); err != nil {
	return err
}
web := &http.Server{Addr: ":8080", Handler: gw, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 2 * time.Minute}
```

The [registration and shutdown example](#3-register-and-serve) starts both listeners.

## Migrate from v0.1

| Previous API | New API |
| --- | --- |
| `trans.Status(codes.NotFound)` | `trans.Status(trans.NotFound)` |
| `trans.Reason` | `trans.Reason` |
| `trans.PublicError` | `rpc.Public` for the gRPC status or `trans.Public` for the HTTP problem |
| `trans.Error` | `*trans.Problem`. Use `Code.String()` for the code name and `Details` for ProtoJSON details. |
| `trans.Options` interceptor and stats fields | `rpc.Options` |
| Other `trans.Options` fields | `rest.Options` |
| `trans.Options.ServerOptions()` | `rpc.Options.ServerOptions()` |
| `trans.NewEndpoint`, `trans.Endpoint` | `rpc.NewEndpoint`, `rpc.Endpoint` |
| `endpoint.Gateway()` | `rest.Mount(endpoint, opts)` |
| `trans.NewGateway` | `rest.New` |
| `trans.Dial`, `trans.ClientOptions` | `rpc.Dial`, `rpc.ClientOptions` |
| `trans.MetadataCarrier` | `rpc.MetadataCarrier` |
| `github.com/luminyra/trans/mw` | `github.com/luminyra/trans/rpc/mw` |
| `github.com/luminyra/trans/route` | `github.com/luminyra/trans/rest/route` |
| `Gateway`, `Service`, `Binding`, `Message`, `Unary`, `ServerStream`, `ClientStream`, `SSE`, `WebSocket`, `HTTPOption`, `Body`, `Resume`, `ResponseBody`, `ProtobufSubprotocol`, `SSEServer`, `WebSocketServer`, `WebSocketStream`, `Emitter` | Move from `trans` to `rest`. |
| Generated registration | Regenerate with the new generator for `*rest.Gateway`. The `Register<Service>Trans` name and `_trans.pb.go` suffix stay the same. |

<p align="center">
  <img src="https://images.luminyra.dev/luminyra/github/trans/cover.webp?v=1" alt="A hand-drawn four-way splitter on paper, with a brass turntable on a blue base and two colored blocks." width="640">
</p>

## Try the health example

Run the [native gRPC health example](examples/health/main.go) from a source checkout with Go 1.27 or later.

```sh
cd examples/health
go run .
```

```text
NOT_SERVING
SERVING
```

The [gateway registration example](rest/example_test.go) exposes the health service to HTTP and tests both responses. The [Jaeger example](examples/observability/jaeger/README.md) traces an HTTP request through a separate gRPC backend.

## Getting started

In your Go module, install the runtime and the generator:

```sh
go get github.com/luminyra/trans/rpc github.com/luminyra/trans/rest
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
endpoint := rpc.NewEndpoint(":9090", rpc.Options{})
gw := rest.Mount(endpoint, rest.Options{
	SSE:       &sse.Server{},
	WebSocket: &ws.Server{},
})
if err := ordersv1.RegisterOrderServiceTrans(gw, impl); err != nil {
	return err
}
web := &http.Server{Addr: ":8080", Handler: gw, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 2 * time.Minute}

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

`rest.Mount` shares the endpoint's `rpc.Options`: the endpoint installs its interceptors and stats handlers on the native server, and the gateway applies them to browser calls, which reach the implementation in-process. Call `rest.Mount` once per endpoint and keep the gateway for serving and shutdown. A second call for the same endpoint panics, even after the gateway shuts down. Register every service before the servers start. `Register` checks for duplicate services, missing streaming servers and conflicting routes, and installs nothing when a check fails, so services registered earlier keep working.

Once registration succeeds, call `endpoint.SetReady(true)` when the application is ready (the endpoint starts `NOT_SERVING`), and `endpoint.Start(ctx)` opens the native gRPC listener; `endpoint.Addr()` reports its address. Serve the gateway on the HTTP port, and shut down in the order shown: the gateway drains browser streams before the HTTP server stops, then the endpoint stops gRPC. [luminyra/srv](https://github.com/luminyra/srv) runs this lifecycle for you. The [registration example](rest/example_test.go) demonstrates the browser path through manual bindings.

## Common tasks

### Serve gRPC, HTTP/JSON and health checks as one server

`rest.NewServer` puts the endpoint, the gateway, the HTTP server and the health checks together, so a service states only what is its own:

```go
server := rest.NewServer(rest.ServerOptions{
	GRPCAddr: ":9090", HTTPAddr: ":8080", Logger: logger,
	Middleware:      []mw.Server{mw.Identify(identify), mw.Log(logger, mw.LogConfig{}), mw.Authorize(authorize)},
	Gateway:         rest.Options{SSE: &sse.Server{}, WebSocket: &ws.Server{}},
	Handlers:        map[string]http.Handler{"GET /.well-known/jwks.json": jwks},
	HTTPMiddleware:  []func(http.Handler) http.Handler{accessLog},
	Instrumentation: oteltrans.Instrumentation(ins), // github.com/luminyra/obs/oteltrans
})
if err := ordersv1.RegisterOrderServiceTrans(server.Gateway(), impl); err != nil {
	return err
}
app.Add(srv.Serve("server", server)) // github.com/luminyra/srv starts, readies and drains it
```

Every RPC, native or from the gateway, runs panic recovery and a deadline (10 seconds for unary calls unless the caller asks for less; see `ServerOptions.Deadline`), then `Middleware`. `GET /livez` always answers 200, and `GET /readyz` follows `SetReady`, or the handler in `ServerOptions.Ready`, such as srv's `App.ReadyHandler`. Both probes bypass `HTTPMiddleware` and the HTTP instrumentation, so they leave no access log records or spans. The HTTP server reads request headers within 5 seconds (`ServerOptions.ReadHeaderTimeout`) and closes keep-alive connections idle for 2 minutes (`ServerOptions.IdleTimeout`). `Shutdown` drains the gateway and HTTP together, then gRPC. `Server` has the methods srv expects of an endpoint, including `Close` and `SetReady`; without srv, call `Start`, `SetReady(true)`, `Wait` and `Shutdown` yourself.

### Find the client behind a reverse proxy

Set `ServerOptions.TrustedProxies` to the proxies' addresses. A request from one of them is attributed to the client its `X-Forwarded-For` names: the rightmost address that is not itself a trusted proxy. That address becomes the request's `RemoteAddr` before any middleware, so access logs see it, and the peer of the RPCs the gateway makes for the request, so `peer.FromContext` in an interceptor finds the browser's address on gateway calls and the caller's on native ones. `X-Forwarded-For` from anyone else is ignored. A plain `net/http` service gets the same with `trans.TrustProxies(prefixes...)`.

```go
server := rest.NewServer(rest.ServerOptions{
	// ...
	TrustedProxies: []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")},
})
```

### Protect an HTTP service from overload

The root module has HTTP middleware over the [resil](https://github.com/luminyra/resil) limiters, for `rest.ServerOptions.HTTPMiddleware` or any `net/http` router:

```go
perClient, _ := resil.NewKeyedLimiter(resil.LimiterConfig{Rate: 20, Burst: 40}, 100_000)
slots, _ := resil.NewBulkhead(resil.BulkheadConfig{MaxConcurrent: 512})
handler := trans.Chain(mux,
	trans.TrustProxies(netip.MustParsePrefix("10.0.0.0/8")), // RemoteAddr is the client
	trans.LimitKeyed(perClient, nil),                         // 429 per client IP
	trans.Bulkhead(slots),                                    // 503 beyond 512 at once
	trans.Timeout(10*time.Second))                            // 504 when the handler runs out of time
```

`trans.Limit(limiter)` applies one rate to every request. `trans.LimitKeyed` gives each caller its own bucket: the key function names the caller, such as an account or an API key, and `nil` uses `trans.RemoteIP`. A request for which the key is `""` is not limited. A request waits for a token or a slot up to the limiter's `MaxWait`, then gets a 429 (`RESOURCE_EXHAUSTED`) or 503 (`UNAVAILABLE`) problem; resil does not report when the next token is due, so no `Retry-After` is sent.

`trans.Timeout` gives the handler a context that ends after the duration and makes a body read that is still blocked fail, so a stalled upload cannot hold the handler. It never abandons a running handler and does not buffer the response, unlike `http.TimeoutHandler`; a handler that returns without writing after the deadline gets a 504 problem. Like `trans.TrustProxies`, it hands the `ServeMux` pattern of the request back to the middleware outside it. Leave probes and long-lived streams, such as Server-Sent Events, outside these middleware.

### Allow browsers from other origins

`trans.CORS` answers preflights and adds the CORS headers for the origins you list. A pattern such as `https://*.example.com` admits every subdomain; `CORSConfig.AllowOrigin` decides origins the list does not name, such as those each tenant registered.

```go
cors := trans.CORS(trans.CORSConfig{
	AllowedOrigins:   []string{"https://app.example.com", "https://*.preview.example.com"},
	AllowedMethods:   []string{"GET", "POST", "PUT", "DELETE"},
	AllowedHeaders:   []string{"Content-Type", "Authorization"},
	ExposedHeaders:   []string{"ETag", "Location"},
	AllowCredentials: true,
	MaxAge:           10 * time.Minute,
})
handler := trans.Chain(mux, cors)
```

A preflight from an admitted origin, for an admitted method and headers, gets 204 and never reaches the handler; any other preflight gets a 403 problem. Other requests always reach the handler, with the CORS headers only for admitted origins, so same-origin requests, which may carry `Origin` too, are unaffected. Every response gets `Vary: Origin`. Without `AllowedMethods` a preflight admits GET, HEAD and POST, and without `AllowedHeaders` the safelisted headers and `Content-Type`; `"*"` admits any. `"*"` as an origin cannot be combined with credentials. `CORS` panics on an invalid configuration; call `CORSConfig.Validate` first when it comes from a file. CORS controls what pages may read, not what they may send: keep `http.CrossOriginProtection` or tokens against cross-site request forgery.

Use `trans.Chain(mux, trans.PathPrefix("/v1/admin/", cors))` to apply this policy only to paths starting with `/v1/admin/`. The middleware is built once and the request path stays intact.

### Call HTTP services

Package `github.com/luminyra/trans/client` holds the client-side counterparts of the `rpc/mw` client interceptors. They wrap an `http.RoundTripper`:

```go
c := &http.Client{Transport: client.Chain(nil, // nil is http.DefaultTransport
	client.Retry(resil.Retry{Attempts: 3, Jitter: 0.2}),
	client.Breaker(resil.BreakerConfig{FailureRate: 0.5, Window: 10 * time.Second, MinRequests: 20}),
	client.Timeout(2*time.Second))} // per attempt; put it first to bound them all
```

`client.Retry` retries only requests that can be sent again: GET, HEAD, OPTIONS, TRACE, PUT and DELETE, or any method with an `Idempotency-Key` header, without a body or with one that `GetBody` replays, as `http.NewRequest` sets up for byte and string readers. It retries transport errors and 429, 502, 503 and 504 responses; set `resil.Retry.Retryable` to choose, where a response appears as an error with an `HTTPStatus() int` method. A `Retry-After` header replaces the backoff, and when it asks for longer than `MaxDelay` or the request's deadline allows, the response is returned instead. `client.Breaker` keeps a breaker per host (1024 by default, configurable via `client.BreakerWithLimit`. Only idle closed circuits can be evicted. While every slot is protected, requests to new hosts run without retaining their circuit) and counts transport errors and 5xx responses as failures; while it is open, requests fail at once with an error that matches `resil.ErrOpen` and maps to 503. `client.Timeout` covers reading the body too, except for a 101 Switching Protocols response, whose writable body is the upgraded connection and outlives the timeout. Its error matches `resil.ErrTimeout`, so the retry and the breaker treat an attempt that took too long as a failure but leave a request its caller cancelled alone. `client.Retry` and `client.Breaker` panic on an invalid configuration.

### Fetch URLs that users supply

A client that fetches URLs your users give it, such as webhooks to tenant endpoints, link previews or avatars by URL, can be pointed at `http://169.254.169.254/` to read the cloud's instance credentials, or at an admin port on localhost. A `client.Guard` refuses such destinations:

```go
guard, err := client.NewGuard(client.GuardConfig{
	Ports: []uint16{80, 443}, // optional; empty allows any port
})
webhooks := guard.Client(nil) // nil copies http.DefaultTransport
webhooks.Timeout = 10 * time.Second
webhooks.Transport = client.Chain(webhooks.Transport, client.Retry(resil.Retry{Attempts: 3}))

if err := guard.CheckURL(u); err != nil { // when the tenant registers the URL
	return err
}
```

The guard checks the IP address of every connection in the dialer's `Control` hook, after DNS resolution and right before connecting, so a host name that resolves to a public address when the URL is registered and to `127.0.0.1` when it is fetched (DNS rebinding) is still refused, and so is a redirect to one. It blocks loopback, unspecified, private (RFC 1918 and IPv6 unique local), link-local (including the metadata service), carrier-grade NAT (`100.64.0.0/10`), multicast, broadcast and the reserved, documentation and benchmarking ranges, and the IPv4-mapped, IPv4-compatible, NAT64 and 6to4 forms of those. `GuardConfig.Allow` opens prefixes that would be blocked, such as `127.0.0.0/8` in tests; `Deny` adds prefixes, and wins over `Allow`; `Ports` restricts ports. Only TCP and UDP to IP addresses are dialed. Refusals match `client.ErrBlocked` and `resil.ErrRejected`, so `client.Retry` does not retry them and `client.Breaker` does not count them.

`Client` follows up to `MaxRedirects` redirects (five by default; negative returns the redirect response), each checked by `CheckURL` for scheme `http` or `https`, the port and a literal IP address, `localhost` included, before it is dialed. To guard a transport or dialer of your own, use `guard.Transport(base)`, which copies `base` with `DialContext` set to the guard's and drops `base`'s other dial functions, `guard.DialContext`, or `guard.Control` as a `net.Dialer`'s `Control`, and set `guard.CheckRedirect` on the client.

A proxy defeats the check: the dialer then connects to the proxy, which resolves the target itself. `Transport` therefore sets no proxy, ignoring `HTTPS_PROXY`. If outbound traffic must go through a proxy, the proxy has to enforce the policy itself, as [Smokescreen](https://github.com/stripe/smokescreen) does, and a `Transport` you give a `Proxy` again checks only the proxy's address.

### Log every call

```go
mw.Log(logger, mw.LogConfig{})
```

`mw.Log` writes one record per finished call with `rpc.method`, `rpc.code`, `duration` and the error the handler returned, before it is filtered for the client, so the log keeps the cause the client never sees. It never logs requests or responses. Calls that succeed log at Debug, client errors such as `NotFound` at Info, `DeadlineExceeded` at Warn and server faults such as `Internal` or `Unavailable` at Error; set `LogConfig.Level` to change that, and `LogConfig.Quiet` to write only the calls that warn or fail, keeping no access log. Put it after the middleware that identifies the caller, so a log handler can add the caller from the context, and before the middleware that may reject the call.

### Call a server in another process

Set `Options.Conn` to a `*grpc.ClientConn`. Browser bindings then call through that connection instead of in-process, and the remote server's options apply as usual. A gateway that only fronts a remote server needs no gRPC server of its own: create it with `rest.New(nil, opts)` and register services without `Install`.

### Serve TLS and HTTP/2

`rest.Server` serves HTTP/1 by default. Give it a `TLSConfig` to serve TLS, and HTTP/2 is negotiated with ALPN; use `GetCertificate` to rotate certificates without a restart:

```go
server := rest.NewServer(rest.ServerOptions{
	GRPCAddr: ":9090", HTTPAddr: ":8443",
	TLSConfig:      &tls.Config{GetCertificate: certs.Get},
	HTTP2:          &http.HTTP2Config{MaxConcurrentStreams: 250},
	MaxHeaderBytes: 64 << 10,
})
```

`GRPCTLS` does the same for the gRPC listener; calls through the gateway stay in process. With a `seal/workload` identity, both listeners serve mutual TLS and the caller's certificate names its service:

```go
server := rest.NewServer(rest.ServerOptions{
	GRPCAddr: ":9090", HTTPAddr: ":8443",
	GRPCTLS: id.ServerTLS(), TLSConfig: id.ServerTLS(),
	Middleware: []mw.Server{mw.Workload(id.Authenticate)},
})
```

Behind a load balancer that speaks HTTP/2 without TLS, add `UnencryptedHTTP2` to `Protocols`:

```go
var protocols http.Protocols
protocols.SetHTTP1(true)
protocols.SetUnencryptedHTTP2(true)
server := rest.NewServer(rest.ServerOptions{HTTPAddr: ":8080", Protocols: &protocols})
```

### Front services from descriptors

A gateway that fronts services it was not compiled with builds their bindings from descriptors. Load them from a descriptor set (`buf build -o api.binpb`, or `protoc --descriptor_set_out --include_imports`) or from the server's reflection, and install them with `Replace` or `ReplaceAll`, which a reload can call again:

```go
conn, _ := rpc.Dial("dns:///orders:9090", rpc.ClientOptions{})
gw := rest.New(nil, rest.Options{GRPCWeb: true})

reload := func(ctx context.Context) error {
	files, err := rest.ReflectFiles(ctx, conn, "orders.v1.OrderService")
	// or: var set descriptorpb.FileDescriptorSet; proto.Unmarshal(data, &set); files, err := protodesc.NewFiles(&set)
	if err != nil {
		return err
	}
	services, err := rest.DynamicServices(files, conn, "orders.v1.OrderService")
	if err != nil {
		return err
	}
	return gw.ReplaceAll(services...)
}
```

The bindings read the same `google.api.http`, `trans.v1.sse` and `trans.v1.ws` options as the generator, reject the same mistakes, and behave as generated bindings do: the same routing, errors, forwarded headers, timeouts and limits. Each service calls its own connection, so one gateway can front many backends. `Replace` checks every service before it changes anything and swaps the route table in one step, so a request sees either the old routes or the new ones; requests in progress finish on the binding they matched, so close a replaced connection only after they drain. `ReplaceAll` removes the replaceable services it does not list, and a route may move from one service to another in the same call. Services added with `Register` cannot be replaced or removed.

Dynamic bindings use dynamicpb messages, which cost about a quarter more allocations than generated types; see Performance. Over the in-process connection they cannot work, so give them a real connection.

### Serve gRPC-Web

Set `Options.GRPCWeb` and browsers can use a gRPC-Web client, such as grpc-web or Connect's gRPC-Web transport, against the same gateway, at `/package.Service/Method`. It serves the services the gateway reaches through a connection: services from `DynamicService`, including methods without HTTP options, and every registered service when `Options.Conn` is set. The gateway forwards each message as its wire bytes, without decoding it, and puts the status in a trailer frame at the end of the body, so unary and server-streaming calls work over HTTP/1.1. Both `application/grpc-web` and the base64 `application/grpc-web-text` are supported; compressed messages are not. Status messages and details pass through the same filtering as HTTP errors, and only the metadata that `ResponseHeaders` lists reaches the browser, as headers or trailers. Clients send metadata as headers, which `ForwardHeaders` must list. A cross-origin client needs a CORS policy, for example in `WrapGateway`, and its origin in `CrossOrigin`. Services that run in-process answer `Unimplemented`; to serve them over gRPC-Web, point a gateway's `Options.Conn` at their gRPC listener.

### Share interceptors and telemetry

Put interceptors and stats handlers, such as `otelgrpc.NewServerHandler()`, in `rpc.Options.UnaryInterceptors`, `StreamInterceptors` and `StatsHandlers`. `NewEndpoint` installs them on the native server, and in-process calls run them too, so both paths are handled and observed alike. Other server options, such as credentials or message size limits, go after `opts` in `NewEndpoint` and do not apply in-process. With a server created another way, install them with `opts.ServerOptions()`, which also adds the error filtering and panic recovery that `NewEndpoint` and in-process calls apply, and create the gateway with `rest.New(server, rest.Options{RPC: opts})`.

To correlate browser requests, native gRPC calls and application logs, configure
an OpenTelemetry tracer provider, wrap the gateway in HTTP instrumentation and
set `Options.Propagate` (see [Forward request headers](#forward-request-headers)).
Use the server stats handler for both gRPC paths. When the gateway is mounted
under a prefix of a `http.ServeMux`, such as `/`, set `Options.Route` to
`telemetry.SetHTTPRoute` so HTTP spans and metrics are named after the matched
binding, such as `POST /v1/orders`, rather than the prefix. The [observability example](examples/observability)
shows the complete setup with `obs` and `obs/telemetry`.

### Declare bindings by hand

The generated `Register<Service>Trans` is a thin call to `Gateway.Register`, so you can also write it yourself, for example without Buf or for a service you do not own:

```go
client := ordersv1.NewOrderServiceClient(gw.Conn())
err := gw.Register(rest.Service{
	Name:    "orders.v1.OrderService",
	Install: func(s grpc.ServiceRegistrar) { ordersv1.RegisterOrderServiceServer(s, impl) },
	Bindings: []rest.Binding{
		rest.Unary("GET /v1/orders/{id}", client.GetOrder),
		rest.ServerStream("GET /v1/orders", client.ListOrders),
		rest.SSE("GET /v1/orders:events", client.ListOrders, (*ordersv1.Order).GetId, rest.Resume("after")),
		rest.WebSocket("GET /v1/orders:session", client.OrderSession),
	},
})
```

Every binding takes the HTTP method and path template like `http.ServeMux`; `SSE` and `WebSocket` accept only `GET`, and a `WebSocket` path has no variables. A path variable names a field that is neither repeated nor a map, of a scalar, enum or one-value well-known type such as `google.protobuf.Timestamp`, and a single-segment variable never matches an empty segment, so `/v1/orders/` does not match `/v1/orders/{id}`. Bindings of one method may overlap when one is more specific, and the most specific matching binding handles the request whatever the order of registration: `GET /users/me` wins over `GET /users/{id}`, which wins over `GET /{path=**}`. `Register` rejects bindings that match a common path with neither more specific. A binding without a custom verb does not match a path whose last segment ends with a registered verb, so with `POST /v1/items/{id}:cancel`, `DELETE /v1/items/abc:cancel` answers 405 instead of deleting item `abc:cancel`. `rest.Body` and `rest.ResponseBody` correspond to `body` and `response_body` in `google.api.http`. `SSE` takes an optional event ID getter (or `nil`) and the `rest.Resume` option for `resume_field`.

### Response conventions

Use the Protobuf response type for a successful RPC. HTTP bindings serialize
that message as JSON, or a selected field when `response_body` is configured.
Define collection fields and pagination on the response message. An endpoint
that returns a single resource can expose the resource directly. Keep
application-wide JSON wrappers at the HTTP boundary of products that use them.

Use a canonical transport status for failures. A handler can return
`status.Error` for a client-safe error, or an `errs` error with
`trans.Status(trans.NotFound)` for the canonical code and `errs.Public` for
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

An error can pass through several layers that each set `trans.Status`, `errs.Public` or `trans.Reason`. The outermost value of each wins, so the layer closest to the API decides what the client sees. An explicit `trans.Status` also takes precedence over the code trans would infer from a wrapped error, such as 400 for a veto validation error or 504 for `context.DeadlineExceeded`:

```go
rows, err := db.Query(ctx, q)
if err != nil {
	// Unavailable, even when err wraps ctx.Err().
	return errs.Wrap(err, "query orders", trans.Status(trans.Unavailable), errs.Public.Attr("Orders are unavailable. Try again later."))
}
```

Each attribute is read on its own, so a layer that changes the status should give a matching `errs.Public` message too. An error with its own `Problem()` method still supplies its complete public form. So does a native gRPC status in the chain, unless a layer outside it sets `trans.Status`: then `rpc.Public` and `rpc.HTTPProblem` use that status, as `trans.Public` does, so gRPC and HTTP clients see the same code:

```go
order, err := inventory.Reserve(ctx, req)
if status.Code(err) == codes.FailedPrecondition {
	// FailedPrecondition with this message, not the downstream status.
	return nil, errs.Wrap(err, "reserve", trans.Status(trans.FailedPrecondition), errs.Public.Attr("Out of stock."))
}
```

`rpc.Public` filters native gRPC errors. The gateway calls `rpc.HTTPProblem` to convert an error for HTTP. A detail that it cannot encode, such as one whose type only the service knows, is left out of the answer and logged at level Warn; the status, the message, the reason and the other details reach the client. Call `rpc.HTTPProblem` directly when writing a custom HTTP adapter. When `Options.Conn` reaches a server that is not an RPC endpoint configured with the error filter, the gateway cannot tell which messages are safe, so browsers get each status code with a generic message.

By default the body is RFC 9457 problem details, such as `{"title":"Not Found","status":404,"detail":"order 42 not found","code":"NOT_FOUND"}`. To use your own format, set `Options.ErrorBody` and return the body; the gateway encodes it as JSON. It covers every error before the response starts: routing, binding, unary RPCs, SSE before the first event and rejected WebSocket handshakes.

```go
type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	TraceID string `json:"trace_id,omitempty"`
}

opts.ErrorBody = func(r *http.Request, e *trans.Problem) any {
	body := apiError{Code: e.Code.String(), Message: e.Message}
	if sc := trace.SpanContextFromContext(r.Context()); sc.IsValid() {
		body.TraceID = sc.TraceID().String()
	}
	return body
}
```

The example imports `go.opentelemetry.io/otel/trace` and includes the ID only
when HTTP instrumentation has provided a valid span context.
`e.Code` is a canonical `trans.Code` with a string name such as `NOT_FOUND`. `e.Message` is the public message, and `e.Details` contains ProtoJSON details. `e.Status` starts with the mapped HTTP status and can be overridden for an existing client contract. Return `nil` to keep problem details.

Handlers and middleware around the gateway, such as authentication, can answer in the same format with `gw.WriteError(w, r, err)`. An application that renders a filtered gRPC error itself can call `rpc.HTTPProblem` to obtain the mapped fields, and log its error, which names the details that were left out.

### Translate error messages

Error messages can follow the client's `Accept-Language`. trans takes a
`Translator`, one method, and does not depend on a translation library:

```go
type Translator interface {
	Translate(acceptLanguage, key string, params map[string]any) (string, bool)
}
```

A bundle from [`luminyra/glot`](https://github.com/luminyra/glot) is one, and
comes with English and Simplified Chinese for everything veto and trans say.
Set it once:

```go
bundle, err := glot.Load(glot.Options{Default: "en"}, locales)

// gRPC and its gateway: handler, validation and routing errors.
endpoint := rpc.NewEndpoint(":9090", rpc.Options{Translator: bundle})
gw := rest.Mount(endpoint, rest.Options{})
// Or rest.NewServer(rest.ServerOptions{Translator: bundle, ...}), which
// also covers the errors of its other HTTP handlers and middleware.

// Plain net/http services.
handler := trans.Chain(mux, trans.Localize(bundle))
```

`rpc.Options.Translator` installs the interceptor itself, outside panic
recovery and your interceptors, so it sees all their errors. For chains
assembled by hand, such as for a `grpc.NewServer` of your own without
`Options.ServerOptions`, use `mw.Localize(bundle)`. Having both translates
once.

The keys are looked up in this order:

| Key | Translates | Params |
| --- | --- | --- |
| `<domain>/<REASON>` | The message of an error with `trans.Reason` or a `trans.Domain` error | `trans.Params` |
| `veto/<REASON>` | Each veto violation, including `INVALID_TYPE` and `INVALID_VALUE` from `ReadJSON`, and the message joined from them | `Violation.Params`; the type name from `veto/type/<name>` |
| `field/<path>` | A field's name in the joined message, such as `field/items.sku` or `field/sku` for `items[1].sku`; optional | `index`, `position` |
| `veto/format/...` | How names, messages and violations are joined | |
| `trans/<CODE>` | A message that is only the default status text, such as `Not Found`; `trans/HTTP_405` and so on for other statuses | |
| `trans/INVALID_JSON`, `INVALID_BODY`, `INVALID_REQUEST`, `UNREADABLE_BODY`, `INVALID_QUERY` | The fixed messages for a request that cannot be read | |

Pass the values a translation mentions where the error is returned, and name
them where it is declared:

```go
var errOrderNotFound = orders.Error(trans.NotFound, "ORDER_NOT_FOUND", "Order not found.", "id")

return errs.Wrap(errOrderNotFound, "load order", trans.Params("id", id))
```

A translation that cannot be rendered, for a missing key or parameter, leaves
the English message; glot logs it once. So that CI finds it first, give the
declared errors to the bundle in a test:

```go
if err := bundle.Require(trans.Messages(errOrderNotFound, errOrderClosed)); err != nil {
	t.Error(err) // a locale lacks a key, or uses an undeclared parameter
}
```

Only the message and the violation descriptions change; status, code, domain,
reason, fields and other details stay. A message of your own, such as
`errs.Public` text without a reason, is left as it is. Translation is by
reason, so a custom rule that reuses a built-in reason such as `REQUIRED`
gets the built-in translation: give a rule with its own wording its own
reason.

The server reads the `accept-language` metadata, which gRPC clients set
themselves and the gateway copies from the `Accept-Language` header. Between
services, forward it with `mw.Propagate("accept-language")` and
`mw.PropagateOutgoing()`. A server that translated a status says so in a
trailer, so a gateway does not translate it again. Validation messages can
only be translated where the veto error still exists, in the service.

The `rest` gateway reports what does not fit a request the same way, as field
violations: a JSON value of the wrong type, as in `items[2].quantity must be
a number`, and a path or query parameter that cannot be read, is repeated or
conflicts with another. Fields have the names that the client used. A body
that fails for another reason, such as two members of one oneof, gets
`INVALID_BODY` without a field.

A server that must not add `Vary` to every response, such as a proxy, or
wants no cost per request, records the translator once instead:
`server.BaseContext` returning `trans.WithTranslator(ctx, bundle)`.

Outside gRPC and HTTP handlers, such as in a job that records an error for a
user, call `trans.LocalizeError(bundle, language, err)`. A custom error
writer calls `trans.LocalizeRequest(r, trans.Public(err), err)`.

### Share a business error reason

Use `trans.Reason(domain, name)` as an attribute on an `errs.New` or
`errs.Wrap` error. Keep the canonical gRPC code and the public message in
their own attributes:

```go
var reasonOrderNotFound = trans.Reason("orders.example.com", "ORDER_NOT_FOUND")

func lookup(id string) error {
	return errs.New("lookup returned no rows",
		trans.Status(trans.NotFound),
		errs.Public.Attr("order not found"),
		reasonOrderNotFound,
	)
}
```

An API with many such errors declares them through its `trans.Domain`, one
line each, with the code, the reason and the public message:

```go
const orders trans.Domain = "orders.example.com"

var (
	errOrderNotFound = orders.Error(trans.NotFound, "ORDER_NOT_FOUND", "Order not found.")
	errOrderClosed   = orders.Error(trans.FailedPrecondition, "ORDER_CLOSED", "The order is closed.")
)
```

When the domain layer marks its errors with `errs.Code` and `errs.Public`
instead, so that it does not import trans, give the canonical code of each
once. `MapCodes` returns the function that translates them:

```go
var toPublic = orders.MapCodes(map[string]trans.Code{
	"ORDER_NOT_FOUND": trans.NotFound,
	"ORDER_CLOSED":    trans.FailedPrecondition,
})

unary, stream := mw.ServerChain(mw.Log(logger, mw.LogConfig{}), mw.MapErrors(toPublic))
```

The code becomes the reason and `errs.Public` the message. An error without a
public message gets the standard text of its code, such as `Not Found`; its
own text stays in the logs. Errors with other codes pass unchanged. An
error type of the application's own takes part when its `Unwrap` returns an
`errs` error with the code; an `HTTPStatus() int` method alone gives an error
its status, but no reason or message.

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

A client-streaming RPC reads its request body as newline-delimited JSON (`application/x-ndjson` or `application/jsonl`), one message per line, or as one message with `application/json`, and answers once the RPC returns. Path and query values are set on every message, and `Options.MaxRequestBytes` limits each message instead of the whole body, so uploads can be as long as the RPC accepts. When the RPC returns before the upload ends, the gateway stops reading and answers with its result at once. `http.Server.ReadTimeout` still bounds the whole request, so servers that accept long uploads should set `ReadHeaderTimeout` instead.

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

A WebSocket client that offers the `protobuf` subprotocol (`rest.ProtobufSubprotocol`) exchanges each message as one binary frame in the Protobuf wire format, which is smaller and faster to parse than ProtoJSON. Other clients keep ProtoJSON text frames. In both modes an empty text frame half-closes the request stream, and a frame of the other kind closes the session with 1003.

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

`Authorization`, `traceparent`, `tracestate` and `Accept-Language` become gRPC metadata; an `Accept-Language` value that metadata cannot carry is left out. To
continue the RPC from the span that HTTP instrumentation started, rather than
from the incoming `traceparent`, set `Options.Propagate` and inject with the
propagator your HTTP instrumentation uses. trans itself does not depend on
OpenTelemetry; `rpc.MetadataCarrier` has the methods of its
`propagation.TextMapCarrier`. With `obs/telemetry`:

```go
opts.Propagate = func(ctx context.Context, md rpc.MetadataCarrier) {
	ins.Propagator().Inject(ctx, md)
}
```

Use `otel.GetTextMapPropagator()` instead only if your application sets the
global propagator; by default it is a no-op and nothing is injected.

When the propagator writes nothing, for example without a valid span, the
incoming trace headers are forwarded. Add other headers, such as `baggage`,
explicitly with `Options.ForwardHeaders`. `Register` rejects `grpc-` names, `-bin`
suffixes and connection-level headers such as `Cookie` and `Host`.

Handlers cannot set HTTP response headers by default: response metadata stays inside gRPC. List the keys that may reach browsers in `Options.ResponseHeaders`, such as `[]string{"Location", "ETag", "Set-Cookie"}`, and set them with `grpc.SetHeader` (or `grpc.SetTrailer` before returning an error). `Unary`, `ServerStream` and `ClientStream` bindings copy them; `Register` rejects `grpc-` and `-bin` keys, connection-level headers and the framing headers the gateway writes itself.

The gateway logs each error it answers with through the logger of its `rpc.Options` (`ServerOptions.Logger` for `rest.Server`, otherwise `slog.Default`): at level Error for 5xx and Debug for 4xx, with the method, the binding's path template, the status and the error, never the body or headers.

### Limit requests

A call deadline (including UnaryTimeout or Grpc-Timeout) takes precedence over the fallback limits, even for long calls. Without one, Options.BodyReadTimeout defaults to 30 seconds for single request bodies (unary, server-streaming and gRPC-Web). Options.ResponseWriteTimeout defaults to 10 seconds for complete HTTP responses and applies to errors after a call expires. Nonpositive settings use these defaults. The gateway preserves existing http.Server read and write timeouts. Individual streaming frames keep their separate 10-second limit.

`Options.MaxRequestBytes` defaults to 4 MiB. It caps the request body for unary and server-streaming bindings, including raw bodies, and each JSON message in a client-streaming upload. Exceeding the limit returns HTTP 413. A raw client-streaming upload is read in chunks of up to 64 KiB with no total size limit. `Options.UnaryTimeout` bounds each unary call, including reading its request body; a client that is still sending the body when it expires gets 408. A `Grpc-Timeout` request header can shorten that deadline, `0n` included, and an expired call answers 504.

The RPC client trusts the `trans-public-status` trailer to mark details as safe to expose. Use it only with trusted backends or remove the marker at a trusted boundary. Use `rpc.InstanceMetadata` to retrieve discovery metadata from a resolved address.

`trans.Recover` aborts the HTTP exchange after a panic in a started response, and re-panics `http.ErrAbortHandler`, even wrapped, without logging it. Custom problem statuses outside 400–599 fall back to the code's error status.

### Shut down

Mark the service not ready, then call `gw.Shutdown(ctx)`: new requests get 503 with `Connection: close`, the SSE and WebSocket servers drain, HTTP server streams end with `UNAVAILABLE`, and other requests in progress finish. It also waits for in-process handlers whose client has left and that are still running, so that the application can close its database next; `inproc.Conn.Drain` does that part alone. Then stop the HTTP server, the endpoint and shared connections. `Gateway`, `Endpoint`, `sse.Server` and `ws.Server` all implement `Shutdown(context.Context) error`.

## Call another service

Keep one connection per downstream service. A `disc:///` target watches the full Protobuf service name and follows changes to its instances. Standard targets such as `dns:///inventory:9090` also work. The default balancer is round-robin. Set TLS to use transport security.

```go
// Timeout bounds unary calls; streams keep their context.
unary, stream := mw.ClientChain(mw.PropagateOutgoing(), mw.Timeout(5*time.Second),
    mw.Retry(resil.Retry{}), mw.Breaker(resil.BreakerConfig{}))
conn, err := rpc.Dial("disc:///inventory.v1.InventoryService", rpc.ClientOptions{
    Discoverer: directory, UnaryInterceptors: unary, StreamInterceptors: stream,
})
if err != nil {
    return err
}
app.Add(srv.Cleanup("inventory-client", func(context.Context) error { return conn.Close() }))
```

A handler may return a downstream error as it is. `Dial` marks every status that a Luminyra endpoint did not filter, such as a connection failure or a status from another gRPC server, and `rpc.Public` then hides its message and details from your callers. It keeps `Canceled`, `DeadlineExceeded` and `Unavailable`, turns `ResourceExhausted` into `Unavailable`, and turns other codes into `Internal`, because a downstream `Unauthenticated` or `InvalidArgument` is not your caller's fault. A status filtered by a Luminyra endpoint stays public. In the handler the error keeps the original status, so you can translate it:

```go
order, err := inventory.Reserve(ctx, req)
if status.Code(err) == codes.FailedPrecondition {
    return nil, errOutOfStock // a public trans error
}
return order, err
```

The marking runs outside the interceptors in `ClientOptions`, so `mw.Retry`, `mw.Breaker` and `mw.Hedge` see the original status. Set `ClientOptions.TrustStatus` only for a server whose statuses your callers may see unchanged. For a connection made without `Dial`, put `mw.Upstream()` first in its chain. The errors of `mw.Bearer` and an open `mw.Breaker` are failures of your service and always reach callers as a generic `Unavailable`.

### Write a service's SDK

A client that sends a secret should not fall back to plaintext. `rpc.DialTLS` is `Dial` with TLS unless its `plaintext` argument is set, and wrapped connections add the credentials, so that several clients can share one connection:

```go
conn, err := rpc.DialTLS(cfg.Address, cfg.Insecure, opts)
if err != nil {
    return nil, err
}
orders := ordersv1.NewOrderServiceClient(rpc.WithDefaultKey(conn, cfg.Key)) // the key, or a user's token
admin := ordersv1.NewAdminServiceClient(rpc.WithKey(conn, cfg.AdminKey))    // always the key

// AsUser makes the calls of the context as a user, in place of the backend.
func AsUser(ctx context.Context, accessToken string) context.Context {
    return rpc.WithBearer(ctx, accessToken)
}
```

`WithBearer` and `WithKey` replace the `authorization` metadata, because servers reject a call with two values. `WithDefaultKey` keeps an authorization that the context already carries. Use `WithKey` where a user's token must not change whom the call acts for. For anything else, such as signing an identity or refusing calls without a key, `rpc.WithContext` runs your function on the context of each call.

## Middleware

`github.com/luminyra/trans/rpc/mw` supplies interceptor pairs. Apply them to the endpoint so browser and native requests share the chain.

```go
unary, stream := mw.ServerChain(mw.Propagate(), mw.Deadline(mw.DeadlineConfig{}),
    mw.Limit(limiter), mw.Bulkhead(bulkhead),
    mw.Authenticate(verifier.Authenticate), mw.Authorize(seal.RequireScopes))
endpoint := rpc.NewEndpoint(":9090", rpc.Options{UnaryInterceptors: unary, StreamInterceptors: stream})
gw := rest.Mount(endpoint, rest.Options{ForwardHeaders: []string{"X-Request-ID"}})
```

Import `trans/v1/access.proto` in the service contract and add `(trans.v1.access)`
to every method covered by this chain. Use `{public: true}` for public methods,
`{}` for any authenticated caller, and `{scopes: ["orders.read"]}` to require a
scope. `mw.Authorize` calls its check for every method that is not public, with
no scopes for `{}`, so the check must also reject an anonymous caller. Omission returns `PermissionDenied`. The standard gRPC health methods
are public. Tenant identity comes from the verified token's `tid` claim.

`mw.Authenticate` skips public methods, rejects a call with more than one `authorization` value before your function runs, as `mw.Identify` does, and turns a failure into `Unauthenticated`, or `PermissionDenied` for an error with a `Forbidden() bool` method. When the credential could not be checked, such as `seal.ErrKeysUnavailable` or another error whose `HTTPStatus()` is 5xx, it returns `Unavailable`, so clients retry instead of signing out. The status message is generic; the returned error wraps your function's error, so `mw.Log` placed before `mw.Authenticate` records the cause. `mw.Limit`, `mw.LimitKeyed`, `mw.Bulkhead` and `mw.Deadline` leave the gRPC health methods alone, so probes succeed under load. When public methods must still know their caller, such as a sign-up method that limits requests per client, use `mw.Identify` instead: it calls your function on every method, with `""` when the request has no credential, and returns your function's errors unchanged. Keep `mw.Authorize` after it to enforce the declared access.

`mw.Workload` learns which service makes a call, apart from the user in `authorization`: it passes your function the TLS state the server verified, `nil` without TLS, and the `service-authorization` metadata, a service token, so pass the `Authenticate` method of a `seal/workload` identity. Its errors map to statuses as with `mw.Authenticate`.

```go
unary, stream := mw.ServerChain(
    mw.Identify(func(ctx context.Context, authorization string) (context.Context, error) {
        if authorization == "" {
            return ctx, nil // anonymous: Authorize admits it only to public methods
        }
        return verifier.Authenticate(ctx, authorization)
    }),
    mw.Authorize(seal.RequireScopes))
```

`mw.LimitKeyed(limiter, key)` gives each caller its own rate limit from a `resil.KeyedLimiter`. The key function receives the context and the full method name and returns the caller's key, such as the account that `mw.Identify` put in the context; `nil` uses `mw.PeerIP`, the client's IP address, which on gateway calls is the browser's address after trusted proxies. A call whose key is `""`, such as one over a Unix socket or in-process with `PeerIP`, is not limited. Rejections return `ResourceExhausted`, like `mw.Limit`.

Use `mw.Bearer` on the outgoing connection with a token source such as
`seal.Forward`. `mw.Propagate` selects `x-request-id` by default. For legacy
forwarding, explicitly select `x-tenant` with `mw.Propagate("x-tenant")`.

To translate domain errors into public ones in one place rather than in every method, put `mw.MapErrors` last in the chain, after `mw.Log`, so the log records the code the client receives:

```go
mw.MapErrors(func(err error) error {
    if errors.Is(err, orders.ErrNotFound) {
        return errOrderNotFound // a public trans error
    }
    return err
})
```

Use `mw.UnaryService("/package.Service/", service, fallback, streamErr)` to give
a unary-only service its own interceptor chain. Streams for that service fail
with `streamErr` before entering either chain. All other services use `fallback`
for both unary and streaming calls. Use `mw.BulkheadWithRejection` when a
service has a specific error for calls that cannot enter the bulkhead, including
cancellation while waiting. Errors from an admitted handler pass through.

Use `mw.Skip` to exempt named methods from a specific interceptor. Unary retries require a read-only or idempotent Protobuf method and a transient status, by default only `Unavailable`; set `resil.Retry.Retryable` or `resil.Hedge.Retryable` to choose. Hedging is limited to read-only unary methods and stops at a status that is not transient. `mw.Breaker` counts `Internal`, `Unknown`, `DeadlineExceeded` and `Unavailable` unless `resil.BreakerConfig.IsFailure` is set, and counts a stream as healthy once it receives headers or a message. `mw.Retry` and `mw.Breaker` panic on an invalid configuration. The outer client timeout covers all attempts.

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

`Serve` waits up to 250 ms for the first event before committing the response, so an error returned early still reaches the client as an HTTP error: pass an `onError` function to write it, or `nil` for problem details. A subscription rejected during shutdown reaches `onError` as an error with an `HTTPStatus()` method. With `nil`, an error with an `HTTPStatus()` method gets that status and any other error 500, which `sse.Server.Logger` records. After that, `Serve` sends heartbeat comments while the stream is idle and cancels `ctx` when the client goes away. The [example](sse/example_test.go) runs a complete stream.

Use `ServeEvents` to give events a type: `emit(sse.Event{Type: "done"})` lets the page close its `EventSource` instead of reconnecting. `sse.Server.Retry` tells browsers how long to wait before reconnecting after the stream ends.

### WebSocket

`ws.Server.MaxMessageBytes` limits messages in either direction to 1 MiB by default. Set `MaxWriteMessageBytes` to a positive value to override only the outbound limit for both `Serve` and `Upgrade`.

```go
sessions := &ws.Server{}
mux.HandleFunc("GET /v1/orders:status", func(w http.ResponseWriter, r *http.Request) {
	sessions.Serve(w, r, func(ctx context.Context) (ws.Stream, error) {
		return orders.StatusStream(ctx) // Send([]byte) error, Recv() ([]byte, error), CloseSend() error
	}, nil)
})
```

An upgraded server connection enforces the configured per-message limit on every outbound frame in a batch and caps writes by WriteTimeout, even after clearing an explicit deadline. A failed keepalive closes the connection. A busy writer may skip a pong. REST WebSocket bindings close with 4000 plus the gRPC status code. Client errors log at Info and server errors at Error.

Each text message from the browser goes to `Send`; each value from `Recv` goes back as a text message until `Recv` returns an error. An empty message calls `CloseSend`, and a `Send` error wrapping `ws.ErrInvalidMessage` closes the session with 1007. Other errors, and panics in the stream's methods, close it with 1011 and are logged with `ws.Server.Logger`. Upgrades from another host are rejected unless `ws.Server.CheckOrigin` allows them; the default compares the `Origin` host and port with the request's and ignores the scheme, so it works behind a proxy that terminates TLS. Idle sessions are kept open with pings. A rejected handshake goes to the last argument, `onError`, with an error whose `HTTPStatus()` method gives the status; `nil` writes problem details.

To handle messages yourself, call `ws.Server.Upgrade` in a handler: it performs the same handshake checks and returns a `*ws.Conn` that you read and write until you close it, and `Shutdown` still drains it. `ws.Server.Subprotocols` lists the subprotocols you support in order of preference; `ws.Subprotocol(ctx)` in the open callback, or `Conn.Subprotocol` after `Upgrade`, returns the one selected. Set `NoHalfClose` when clients send empty messages as data. A `Send` or `Recv` error that implements `ws.CloseReasoner` chooses the close frame's reason as well as its code. `ws.AllowOrigins("https://app.example.com")` admits browsers from listed origins. `Conn.WriteMessages` sends several messages with one system call where it can, `Conn.RemoteAddr` and `Conn.LocalAddr` return the connection's addresses.

Shut both down with `Shutdown(ctx)` before stopping the HTTP server. To
correlate logs with traces on these routes, wrap the router with
`obs/telemetry` HTTP instrumentation and log with the request context.

## How it works

<p align="center">
  <a href="https://images.luminyra.dev/luminyra/github/trans/demo-v2.webp?v=3"><img src="https://images.luminyra.dev/luminyra/github/trans/demo-v2.webp?v=3" alt="HTTP/JSON, SSE and WebSocket requests reach one service through the in-process gateway. Native gRPC clients reach the same implementation through grpc.Server." width="760"></a>
</p>

- **Errors.** Errors before the response starts use `application/problem+json` with `X-Content-Type-Options: nosniff`, for example `{"title":"Not Found","status":404,"detail":"order 42 not found","code":"NOT_FOUND"}`. See [Return errors to browsers](#return-errors-to-browsers) for which messages are shown.
- **Media types.** A request with a JSON body must send `Content-Type: application/json` or another `+json` type, and a client stream may also send `application/x-ndjson` or `application/jsonl`; anything else, including no `Content-Type`, gets HTTP 415. Raw `HttpBody` uploads reject the form media types instead.
- **Cross-origin requests.** Before routing, the gateway runs `http.CrossOriginProtection` and answers 403 to a cross-origin browser request with an unsafe method, so forms and `no-cors` requests from other sites do not reach the RPC, even one without a body. Set `Options.CrossOrigin` to trust other origins, or `Options.AllowCrossOrigin` when every request carries a bearer token instead of cookies.
- **Panics.** `NewEndpoint`, `Options.ServerOptions` and in-process calls recover a panicking handler, fail only that RPC with `INTERNAL`, and log the panic and stack with `Options.Logger`, or `slog.Default()` without one. A chain for them needs no `mw.Recover`.
- **JSON.** HTTP, SSE and WebSocket use the same ProtoJSON options: responses include fields with default values and requests ignore unknown fields.
- **SSE.** A stream waits up to 250 ms (`sse.Server.InitialResponseDelay`) for the first event or an error before committing the response, and sends a `:` heartbeat after 15 s of silence (`HeartbeatInterval`). Errors after the stream starts end it. The response sets `X-Accel-Buffering: no`, so nginx forwards each event without buffering.
- **WebSocket.** The server pings every 30 s (`ws.Server.PingInterval`) so proxies keep idle sessions open, and closes with 1001 a session that sends neither a message nor a pong for twice that time (`ReadTimeout`). When the inbound queue is full, reading pauses for up to 250 ms (`ws.Server.QueueWait`) before closing with 1013; messages that arrive while the stream is still opening wait for it without that limit. A `Stream` that implements `ws.BinaryStream` (a `Binary() bool` method returning true) exchanges binary messages, and an error that implements `ws.CloseCoder` with code 1007, 1008, 1011, 1013 or an application code from 4000 to 4999 closes the session with that code. An empty text message half-closes the upstream with `CloseSend`; the connection closes with 1000 once the RPC returns. An idle `ws.Conn` holds no buffers: a frame header is read into a 128-byte field of the connection, and the rest of a frame into a pooled 4 KiB buffer kept only while it holds unread bytes; frames are assembled in a pooled buffer only while they are written, still with one write per frame. The upgrade also drops the 8 KiB of hijacked `bufio` buffers that `net/http` keeps while the handler runs. A connection from `Upgrade` whose handler waits in `ReadMessage` costs about 12.6 KB of server memory (4.4 KB of heap, mostly the `http.Server`'s request, and the goroutine's 8 KB stack), down from 24.9 KB; run `go test -run TestIdleMemory -v` in `ws` to measure it.
- **Dynamic bindings and gRPC-Web.** Dynamic bindings share the code of the generated ones: each binding kind is a function of a request factory, a response factory and a call, which the generic constructors fill with generated types and `DynamicService` with dynamicpb types and `ClientConn.Invoke` or `NewStream`. The route table is immutable and published with an atomic pointer, so `Replace` costs nothing on the request path. gRPC-Web calls use a codec that passes message bytes through, so the gateway needs no message types for them.
- **Your responsibilities.** The application owns listeners, authentication and authorization. Unary calls pass through unary interceptors, streams through stream interceptors. Browsers' `EventSource` and `WebSocket` cannot set headers, so authenticate them with cookies or similar at the HTTP entry.

## Performance

Measured with the benchmarks in this repository (`make bench`; Go 1.27, darwin/arm64, Apple M4). Run them on your hardware for numbers that matter to you.

| Setup | Time | Allocations |
| --- | --- | --- |
| Health check through the gateway, in-process | 3.2 µs | 61 |
| … through a loopback gRPC connection | 35 µs | — |
| Unary GET with five query parameters, upstream stubbed | 6.9 µs | 94 |
| … behind 500 routes that share its `/v1` prefix | 7.3 µs | 94 |
| Unary GET with five query parameters, stub connection that encodes and decodes, generated types | 7.7 µs | 110 |
| … the same binding built from descriptors | 8.3 µs | 135 |
| Unary POST with a JSON body, stub connection, generated types | 9.6 µs | 136 |
| … built from descriptors | 10.5 µs | 166 |
| Unary gRPC-Web call, stub connection | 1.3 µs | 36 |
| … gRPC-Web text | 1.5 µs | 38 |
| Route miss among 500 routes | 0.45 µs | 7 |
| SSE event from an in-process stream, ProtoJSON included | 0.61 µs | 3 |
| WebSocket echo round trip over loopback, 64 bytes | 17 µs | 5 |
| 16 WebSocket messages of 64 bytes to a loopback peer, `WriteMessage` each | 26 µs | 0 |
| … one `WriteMessages` batch | 1.7 µs | 0 |
| `trans.Limit`, request admitted | 47 ns | 0 |
| `trans.LimitKeyed` by client IP, request admitted | 60 ns | 0 |
| `trans.Bulkhead`, request admitted | 18 ns | 0 |
| `trans.Timeout` | 0.41 µs | 12 |
| `trans.CORS`, request from a wildcard origin | 62 ns | 0 |
| `trans.CORS`, preflight | 0.14 µs | 0 |
| `client.Retry`, first attempt succeeds | 8 ns | 0 |
| `client.Breaker`, closed | 24 ns | 0 |
| `client.Timeout` | 0.22 µs | 6 |
| `client.Guard.CheckAddr`, public IPv6 address, port allow-list | 54 ns | 0 |
| `mw.LimitKeyed` by peer IP, call admitted | 0.10 µs | 1 |
| `trans.Localize`, request without an error | 0.10 µs | 4 |
| `trans.LocalizeError`, two veto violations | 2.3 µs | 64 |
| Gateway forwarding `Accept-Language`, added to a request that sends it | 0.11 µs | 4 |

The middleware rows measure the middleware alone, with a handler or transport that does nothing. `trans.CORS` computes its header values once and shares them between responses. `trans.Timeout` and `client.Timeout` pay for the timer context and the copied request. `mw.LimitKeyed` allocates the peer's address string.

Routes are indexed by their literal path prefix, so a request only tries the routes that share its prefix, and each binding resolves its body, path and resume fields once at registration.

## API at a glance

| Module | API |
| --- | --- |
| trans | `Code`, `Status`, `Reason`, `Domain`, `Problem`, `Public`, `WriteError`, `HandlerFunc`, `ReadJSON`, `JSONBody`, `ErrTrailingJSON`, `WriteJSON`, `Chain`, `Recover`, `TrustProxies`, `Limit`, `LimitKeyed`, `RemoteIP`, `Bulkhead`, `Timeout`, `CORS`, `CORSConfig`, `Translator`, `Params`, `Localize`, `LocalizeError`, `LocalizeProblem`, `LocalizeRequest`, `Messages` |
| trans/client | `Middleware`, `Chain`, `Timeout`, `Retry`, `Breaker`, `BreakerWithLimit`, `Guard`, `NewGuard`, `GuardConfig`, `ErrBlocked`, `DefaultMaxRedirects` |
| rpc | `Endpoint`, `NewEndpoint`, `Options.ServerOptions`, `Options.Interceptors`, `Dial`, `DialTLS`, `ClientOptions`, `WithBearer`, `WithKey`, `WithDefaultKey`, `WithContext`, `Public`, `HTTPProblem`, `Upstream`, `MetadataCarrier`, `LocalizeError`, `LocalizedKey`, `mw.Localize`, `inproc.Conn`, `inproc.NewConn`, `inproc.WithCaller`, `inproc.Addr` |
| rest | `New`, `Mount`, `Gateway.Register`, `Gateway.Replace`, `Gateway.ReplaceAll`, `Gateway.Remove`, `Gateway.Conn`, `Gateway.WriteError`, `Gateway.Shutdown`, `Options`, `Service`, the binding constructors, `DynamicService`, `DynamicServices`, `ReflectFiles`, `Server`, `ServerOptions` |
| sse and ws | `sse.Server`, `ws.Server`, `ws.Stream`, `ws.BinaryStream`, `ws.CloseCoder` |

Run `go doc -all .` from each module to view its API. Run `make examples` to execute the examples.

## Versioning

trans follows [semantic versioning](https://semver.org). The root module is tagged `vX.Y.Z`. The independently versioned submodules use `rpc/vX.Y.Z`, `rest/vX.Y.Z`, `sse/vX.Y.Z`, `ws/vX.Y.Z` and `proto/vX.Y.Z`. Until v1.0.0, a minor release may change the API; every change is listed in the [changelog](CHANGELOG.md). It supports the two most recent Go releases, starting with Go 1.27.

## Contributing

Questions, bug reports and pull requests are welcome. See the [contributing guide](https://github.com/luminyra/.github/blob/main/CONTRIBUTING.md), and report security issues as described in the [security policy](https://github.com/luminyra/.github/blob/main/SECURITY.md). `make check` runs the same checks as CI and needs the [Buf CLI](https://buf.build/docs/cli/installation/). For unpublished dependencies, run `make check GOWORK=/absolute/path/to/go.work`. This mode uses Python 3 to check module metadata against the workspace replacements.

trans was inspired by [grpc-gateway](https://github.com/grpc-ecosystem/grpc-gateway). It is released under the [MIT License](LICENSE).
