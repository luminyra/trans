# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The root module, `sse`, `ws` and `proto` are versioned independently; each entry
names the module it affects when that is not the root module.

## [ws 0.1.1] - 2026-12-06

Released as `ws/v0.1.1`. The other modules are unchanged.

### Security

- `ws`: requires gorilla/websocket at commit e064f32 (2025-03-19), which fixes GO-2026-6278, a weak random source for client mask keys in v1.5.3. Gorilla has not tagged a release with the fix. Also requires golang.org/x/net 0.63.0.

## [0.1.1] - 2026-12-06

Released as `v0.1.1` and `proto/v0.1.1`. `sse` and `ws` are unchanged.

### Changed

- Requires gRPC 1.85.0, golang.org/x/net 0.63.0 and genproto 2026-12-02, the versions `obs/telemetry` uses.
- `proto`: protoc-gen-go-trans keeps its own copy of the field path lookup instead of importing the root module's `internal/fieldpath`, so a root release can no longer break the generator. Requires trans 0.1.1 and genproto 2026-12-02.

## [0.1.0] - 2026-12-06

First release.

### Added

- `Gateway` (`NewGateway`), which registers a gRPC service and its browser
  routes in one atomic `Register` call: duplicate services, missing streaming
  servers, conflicting routes and unknown binding fields leave the gateway
  unchanged.
- `Unary`, `ServerStream` (newline-delimited JSON), `ClientStream`, `SSE` and
  `WebSocket` bindings for `google.api.http`, `trans.v1.sse` and `trans.v1.ws`,
  all taking a `"METHOD /path"` pattern, with one set of path and query
  binding rules and one set of ProtoJSON options. GET bindings also answer
  HEAD. `google.api.HttpBody` requests and responses stream raw bytes.
- In-process calls by default, or remote calls through `Options.Conn` with no
  local `grpc.Server` needed. Interceptors and stats handlers in `Options` run
  as on the native server.
- `Endpoint` (`NewEndpoint`), a native gRPC server with an aggregate health
  service, graceful shutdown and panic recovery; `Endpoint.Gateway` returns a
  gateway with the same options. `Options.ServerOptions` gives a plain
  `grpc.Server` the same error filtering and panic recovery.
- Errors: `Status` sets an errs error's gRPC status, `Reason` declares a
  public business reason (gRPC ErrorInfo and an HTTP problem type),
  `PublicError` decides what browsers see, and responses are RFC 9457 problem
  details or the body returned by `Options.ErrorBody`.
- Browser safety: cross-origin unsafe requests are rejected with
  `http.CrossOriginProtection` (`Options.CrossOrigin`,
  `Options.AllowCrossOrigin`), JSON-only request bodies,
  `Options.MaxRequestBytes`, `Options.UnaryTimeout` and `Options.ForwardHeaders`.
- `Options.Propagate` and `MetadataCarrier` to continue RPCs from the active
  HTTP span with any propagator; the root module has no OpenTelemetry
  dependency.
- `Gateway.Shutdown`, which rejects new requests, drains streams and waits for
  requests in progress.
- `route`: the path template package shared by the runtime and the generator.
- `sse`: Server-Sent Events over `net/http` with heartbeats, resume and
  draining, using only the standard library.
- `ws`: WebSocket sessions over gorilla/websocket with text or binary messages
  (`BinaryStream`, `CloseCoder`), subprotocols, bounded queues, half-close and
  ping keepalive.
- `proto`: the `trans.v1` annotations and `protoc-gen-go-trans`.
- Runnable health and Jaeger observability examples and godoc examples.
- Requires Go 1.27 or later.
