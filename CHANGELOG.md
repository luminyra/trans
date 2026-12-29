# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
The root module, `rpc`, `rest`, `sse`, `ws` and `proto` are versioned independently; each entry
names the module it affects when that is not the root module.

## [Unreleased]

## [0.9.0, rpc 0.9.0, ws 0.6.0] - 2026-12-30

Released as `v0.9.0`, `rpc/v0.9.0`, `ws/v0.6.0`.

### Added

- HTTP handlers can use `JSONBody` for bounded single-value decoding and `PathPrefix` for middleware scoped to a URL subtree.
- RPC middleware supports service-specific unary chains and custom bulkhead rejection errors.
- WebSocket servers can configure outbound message limits independently of inbound limits.

## [0.8.2, proto 0.3.5, rest 0.7.2, rpc 0.8.2] - 2026-12-29

Released as `v0.8.2`, `proto/v0.3.5`, `rest/v0.7.2`, `rpc/v0.8.2`.

### Dependencies

- [`trans`](https://github.com/luminyra/trans/compare/v0.8.1...v0.8.2) updates its Go module dependencies, including `resil v0.8.1`, `veto v0.4.1`.
- [`proto`](https://github.com/luminyra/trans/compare/proto/v0.3.4...proto/v0.3.5) updates its Go module dependencies, including `trans/rest v0.7.1`, `trans/rpc v0.8.1`.
- [`rest`](https://github.com/luminyra/trans/compare/rest/v0.7.1...rest/v0.7.2) updates its Go module dependencies, including `resil v0.8.1`, `trans v0.8.1`, `trans/sse v0.3.1`, `veto v0.4.1`.
- [`rpc`](https://github.com/luminyra/trans/compare/rpc/v0.8.1...rpc/v0.8.2) updates its Go module dependencies, including `disc v0.6.0`, `resil v0.8.1`, `seal v0.11.0`, `trans v0.8.1`.

## [0.8.1] - 2026-12-27

Released as `v0.8.1`.

### Changed

- `client`: `Guard.CheckURL` refuses `localhost`, unless `Allow` lists loopback, and an IP address in an unusual form, such as `127.1`, `0x7f000001` or `2130706433`. They were refused only when they were dialed, which is late for a webhook URL that somebody registers.

## [rest 0.7.1] - 2026-12-24

Released as `rest/v0.7.1`.

### Changed

- `rest` requires rpc v0.8.1.

### Fixed

- `rest`: a gRPC status detail that the gateway cannot encode, such as one of a type it does not know, no longer turns the whole answer into a 500 INTERNAL. The detail is left out; the status, the message, the reason and the other details reach the client, and `rest` logs what it left out at level Warn as "http gateway left out error details". `Options.ErrorBody` receives the other details too.

## [rpc 0.8.1] - 2026-12-24

Released as `rpc/v0.8.1`.

### Fixed

- `rpc`: `HTTPProblem` leaves out a status detail that it cannot encode, such as one of a type it does not know. It still returns an error then, but with the complete problem instead of one without details: log it rather than answering 500.

## [rest 0.7.0] - 2026-12-23

Released as `rest/v0.7.0`.

### Changed

- `rest`: `NewServer` no longer adds `mw.Recover`, which repeated the recovery that `rpc.Options` installs. A panic is still answered with INTERNAL and logged with `ServerOptions.Logger`; the record now reads "grpc handler panic", with `method` and `panic`, instead of "RPC handler panicked", with `rpc.method` and `err`. Update log alerts that match the old text.
- `rest` requires trans v0.8.0 and rpc v0.8.0.

### Fixed

- `rest`: `Gateway.Shutdown` waits for in-process handlers that still run after their client has left, until its context ends. It returned while they were running, so the application could close the database under them. The new `inproc.Conn.Drain` in `rpc` does the waiting. A handler that ignores its canceled context now keeps Shutdown waiting, as it does `GracefulStop`.
- `rest`: JSON, raw and error responses carry `Content-Length` and go out in one write instead of two chunks, over HTTP/1. HEAD responses carry the length of the GET response. Middleware that changes the body must remove or replace the header, as for any handler.

## [rpc 0.8.0] - 2026-12-23

Released as `rpc/v0.8.0`.

### Added

- `rpc`: the client side of a service's SDK. `DialTLS` is `Dial` with TLS by default instead of plaintext. `WithKey` returns a connection that sends a key with every call, `WithDefaultKey` one that sends it unless the call's context already carries an authorization, and `WithContext` one that prepares the context of each call with a function. `WithBearer` sets the bearer authorization of a context's calls, replacing one it carries.

### Changed

- `rpc` requires trans v0.8.0.

### Fixed

- `rpc`: `mw.Limit`, `mw.LimitKeyed` and `mw.Bulkhead` pass on a handler's own `resil.ErrRejected`, such as an open breaker of a dependency. They reported it as `ResourceExhausted`, HTTP 429, as if this server were over its limit, and lost the cause.

## [0.8.0] - 2026-12-23

Released as `v0.8.0`.

### Added

- `Domain.MapCodes` returns a function that turns an application's errors into public ones by a table from `errs.Code` to the canonical code, for `mw.MapErrors`. The code becomes the reason and `errs.Public` the message; an error without a public message gets the standard text of its code, never its own.

### Changed

- **Breaking:** `internal/mount`, deprecated since rpc v0.3.0, is gone. rpc up to v0.2.x and rest up to v0.1.x import it: upgrade them together with this module.

### Security

- `client.Guard` checks the IPv4 address inside an IPv4-translated address, `::ffff:0:a.b.c.d` (`::ffff:0:0:0/96`, RFC 2765), as it does for NAT64 and 6to4. It let `::ffff:0:127.0.0.1` through, which leads to an internal host where a network translates such addresses.

## [0.7.1, rpc 0.7.1, rest 0.6.1] - 2026-12-20

Released as `v0.7.1`, `rpc/v0.7.1`, `rest/v0.6.1`.

### Fixed

- `Timeout` hands the pattern that a `ServeMux` inside sets back to the request of the middleware outside, as `TrustProxies` does, so access logs and metrics outside it see `r.Pattern`.
- `Recover` re-panics `http.ErrAbortHandler` without logging it or answering 500 when the panic wraps it, such as `fmt.Errorf("...: %w", http.ErrAbortHandler)`; only a direct wrap was recognized.
- `client.Timeout` passes a 101 Switching Protocols response through unchanged: its body stays the writable upgraded connection, and the timeout no longer covers it.
- `rest`: a client-streaming NDJSON body whose last line has no newline may be one byte longer than `MaxRequestBytes` no more; such a line now fails with 413 like any other line over the limit.
- `rpc`: `mw.Authenticate` rejects a call with more than one `authorization` value with Unauthenticated before its function runs, as `mw.Identify` does; the function used to see `""`, so one that accepts anonymous calls let such a call through.
- `rpc`: when `Endpoint.Start` binds but the server fails to serve, the endpoint forgets the listener, so `Addr` returns nil and `Start` may be retried instead of reporting that it already started.

## [rest 0.6.0, proto 0.3.4] - 2026-12-18

Released as `rest/v0.6.0`, `proto/v0.3.4`.

### Changed

- **Breaking:** `rest`: gateways call registered services through `rpc/inproc` instead of their own copy, so `rest` requires the `rpc` release that adds it. `rest.LocalAddr`, the peer address of in-process calls, is now `inproc.Addr`; the peer of a call the gateway makes for an HTTP request is still the client's address.
- `proto`: requires `rpc` v0.7.0.

## [0.7.0, rpc 0.7.0, sse 0.3.1, ws 0.5.1] - 2026-12-18

Released as `v0.7.0`, `rpc/v0.7.0`, `sse/v0.3.1`, `ws/v0.5.1`.

### Changed

- **Breaking:** the HTTP client middleware and the SSRF guard move from `trans` to the new package `github.com/luminyra/trans/client` in the root module, so `trans` keeps the error model, problem responses, JSON helpers, server middleware and localization. Behavior and error messages are unchanged. Rename as follows:

| Previous API | New API |
| --- | --- |
| `trans.ClientMiddleware` | `client.Middleware` |
| `trans.ChainClient` | `client.Chain` |
| `trans.ClientTimeout` | `client.Timeout` |
| `trans.ClientRetry` | `client.Retry` |
| `trans.ClientBreaker`, `trans.ClientBreakerWithLimit` | `client.Breaker`, `client.BreakerWithLimit` |
| `trans.Guard`, `trans.NewGuard`, `trans.GuardConfig` | `client.Guard`, `client.NewGuard`, `client.GuardConfig` |
| `trans.ErrBlocked`, `trans.DefaultMaxRedirects` | `client.ErrBlocked`, `client.DefaultMaxRedirects` |

### Added

- `rpc`: package `inproc` calls gRPC services registered in the same process, the in-process connection of `rest` gateways, which move to it once this `rpc` release is out. `inproc.NewConn` takes the `rpc.Options` whose interceptors and stats handlers calls run; the `Conn` is a `grpc.ClientConnInterface` for generated clients and a `grpc.ServiceRegistrar` for generated registration. Messages are copied, not serialized. `inproc.WithCaller` sets the peer address that a handler sees, such as an HTTP client's, and other calls report `inproc.Addr`.

### Fixed

- `sse`, `ws`: the problem details they write match `trans.WriteError` for every error status: status 499 has the title `Client Closed Request`, and `ws` uses the full status-to-code mapping instead of a subset (no status that `ws` writes today changes code). A test in each module compares them with the root module's golden file, `testdata/problem-status.golden`, so the dependency-free copies cannot drift.

## [rest 0.5.0] - 2026-12-16

Released as `rest/v0.5.0`.

### Added

- rest: `ServerOptions.GRPCTLS` serves the gRPC listener with TLS, such as mutual TLS from a `seal/workload` identity.

## [rpc 0.6.0] - 2026-12-16

Released as `rpc/v0.6.0`.

### Added

- rpc: `mw.Workload` passes the verified TLS state and the `service-authorization` metadata of each call to a function, such as a `seal/workload` identity's `Authenticate`, to learn the calling service.

## [proto 0.3.3] - 2026-12-15

Released as `proto/v0.3.3`.

- Update generated service documentation and the REST dependency.

## [rest 0.4.0] - 2026-12-15

Released as `rest/v0.4.0`.

- Use REST call deadlines and configurable body and response timeouts. Preserve server deadlines.

## [rpc 0.5.1, ws 0.5.0] - 2026-12-15

Released as `rpc/v0.5.1`, `ws/v0.5.0`.

- Update RPC error classification, limit WebSocket I/O and preserve open circuit state.

## [0.6.0] - 2026-12-15

Released as `v0.6.0`.

- rest uses the call deadline for single-body reads and complete responses. BodyReadTimeout and ResponseWriteTimeout set fallbacks of 30s and 10s. Server timeouts remain in force.

- Configure retained host count with ClientBreakerWithLimit. ClientBreaker still remembers 1024 hosts and preserves open, half-open and active circuits.

- Bound WebSocket and HTTP I/O, map RPC socket closes, abort partial panic responses, validate problem statuses, cap breaker history and namespace discovery metadata.

### Added

- `sse`: `Reader` parses an event stream on the client side, such as a streaming HTTP API response, as the WHATWG standard specifies: CRLF, LF and CR line ends, a leading byte order mark, comments, multi-line data, event types, persistent event IDs (`LastEventID`) and `retry` (`Retry`). Unlike a browser it also dispatches a final event that the stream ends without a blank line. `MaxEventSize` (`DefaultMaxEventSize`, 8 MiB) bounds an event and a line, reporting `ErrEventTooLarge`. Reading allocates nothing per event once its buffers have grown.

## [rpc 0.5.0] - 2026-12-15

Released as `rpc/v0.5.0`.

### Added

- `rpc/mw`: `LogConfig.Quiet` writes only the records above Info, for a program that keeps no access log.

## [proto 0.3.2] - 2026-12-14

### Changed

- Requires trans v0.5.0, `rest` v0.3.0 and `rpc` v0.4.0.

## [rest 0.3.0] - 2026-12-14

### Added

- `rest`: gRPC-Web statuses that the gateway writes are translated.
- **Behavior change:** `rest` answers a request that does not fit its binding with veto field violations: `INVALID_TYPE` or `INVALID_VALUE` for a JSON value in the body, found without reading protojson's error text, and reasons such as `DUPLICATE_PARAMETER` and `CONFLICTS_WITH` for path and query parameters. Messages such as `invalid value for "quantity"` become `quantity must be a number`.
- `rest`: the gateway answers in the language of the request under `trans.Localize`.
- `rest`: `ServerOptions.TLSConfig` serves the HTTP listener over TLS and negotiates HTTP/2 with ALPN; `GetCertificate` replaces certificates without a restart. `Start` fails before listening when the config has no certificate source.
- `rest`: `ServerOptions.Protocols` (`*http.Protocols`) selects HTTP/1, HTTP/2 and unencrypted HTTP/2 (h2c with prior knowledge); `ServerOptions.HTTP2` (`*http.HTTP2Config`) tunes HTTP/2, such as `MaxConcurrentStreams`; `ServerOptions.MaxHeaderBytes` limits request headers. All use net/http only.
- `rest`: `DynamicService` and `DynamicServices` build a service's bindings at run time from its descriptor (`protoreflect.ServiceDescriptor` or `*protoregistry.Files`), reading `google.api.http` (with `additional_bindings`, `body`, `response_body`, custom methods), `trans.v1.sse` and `trans.v1.ws` as protoc-gen-go-trans does. They call the backend through a `grpc.ClientConnInterface` with dynamicpb messages and support unary, server-streaming (NDJSON or raw `HttpBody`), client-streaming, SSE and WebSocket bindings with the typed bindings' error mapping, header forwarding, timeouts and size limits. ProtoJSON resolves `google.protobuf.Any` against the descriptor's files first.
- `rest`: `ReflectFiles` fetches a server's descriptors, with their imports, over gRPC server reflection (`grpc.reflection.v1`).
- `rest`: `Gateway.Replace`, `Gateway.ReplaceAll` and `Gateway.Remove` add, replace and remove route-only services (no `Install`) at run time. Each call checks everything first and publishes the new route table in one atomic step; `ReplaceAll` lets a route move between services in one reload.
- `rest`: `Options.GRPCWeb` serves gRPC-Web (`application/grpc-web`, `application/grpc-web-text`, with or without `+proto`) at `/package.Service/Method` for registered services reached through a connection. Messages are forwarded as wire bytes without decoding; unary and server-streaming calls work over HTTP/1.1 and HTTP/2, with the status in a trailer frame. `ForwardHeaders`, `ResponseHeaders`, `MaxRequestBytes`, `UnaryTimeout`, `CrossOrigin` and `Shutdown` apply.

### Changed

- **Behavior change:** `rest` forwards the `Accept-Language` request header to RPCs as `accept-language` metadata, on in-process and remote calls, without listing it in `ForwardHeaders`. A value that metadata cannot carry is left out.
- **Behavior change:** `rest`: streaming bindings call `RecvMsg` and `SendMsg` on the stream that the client method returns, as the generated `Recv` and `Send` do, and an SSE or NDJSON stream receives every response into one reused message. A hand-written stream that overrides only `Recv` or `Send` must implement `RecvMsg` and `SendMsg` instead. Generated clients are unaffected. SSE events allocate one object fewer.
- Requires `trans` v0.5.0, `rpc` v0.4.0, `disc` v0.3.0, `resil` v0.5.0 and `veto` v0.3.0.

## [rpc 0.4.0] - 2026-12-14

### Added

- `rpc`: `Options.Translator` translates every error of the server, installing the interceptor itself; a `rest` gateway on those options translates its own HTTP errors too, and `rest.ServerOptions.Translator` covers a whole `rest.Server`.
- `rpc`: `mw.Localize` translates the errors of unary and streaming RPCs for their `accept-language` metadata; `rpc.LocalizeError` does it for one error, and the `rpc.LocalizedKey` trailer keeps a gateway from translating a status twice.
- `rpc`: `mw.LimitKeyed(*resil.KeyedLimiter, key)` gives each caller its own rate limit, keyed by `mw.PeerIP` by default, and `mw.PeerIP` returns the IP address of a call's TCP peer.

### Changed

- Requires `trans` v0.5.0, `seal` v0.3.0, `disc` v0.3.0, `resil` v0.5.0 and `veto` v0.3.0.

## [0.5.0] - 2026-12-14

### Added

- `Guard` keeps outbound HTTP away from internal addresses (server-side request forgery), for clients that fetch URLs users supply. It checks each connection's resolved IP in the dialer's `Control` hook, so DNS rebinding and redirects cannot bypass it, and blocks loopback, unspecified, private, unique local, link-local (including 169.254.169.254), carrier-grade NAT, multicast and reserved addresses, including their IPv4-mapped, IPv4-compatible, NAT64 and 6to4 forms. `GuardConfig` adds `Allow` and `Deny` prefixes, a `Ports` allow-list and `MaxRedirects` (`DefaultMaxRedirects`, 5). `NewGuard` returns it with `Client`, `Transport` (which sets no proxy), `DialContext`, `Control`, `CheckRedirect`, `CheckURL` and `CheckAddr`; refusals match `ErrBlocked` and `resil.ErrRejected`. Standard library only.
- Translated error messages: a `Translator` interface, which `github.com/luminyra/glot` bundles satisfy; `Localize` middleware, which makes `WriteError`, `HandlerFunc` and the gateway answer in the request's language; `LocalizeError`, `LocalizeProblem` and `LocalizeRequest`; and `Params` for the values a translated business reason mentions.
- Translated messages name fields by their `field/<path>` labels and join them as the language does (`veto/format/...`); type names and the fixed messages for unreadable requests are translated too.
- `WithTranslator` records a translator in a context, such as a server's base context, and `ContextTranslator` returns it; error responses then carry `Vary: Accept-Language`.
- `Messages` lists the keys that translate a set of errors, so that a test can require them.
- `Domain.Error` takes the names of the params a translation may mention.
- HTTP server middleware over resil: `Limit(*resil.Limiter)` and `LimitKeyed(*resil.KeyedLimiter, key)` answer 429 to requests beyond the rate, globally or per caller (`RemoteIP` by default; an empty key is not limited), `Bulkhead(*resil.Bulkhead)` answers 503 beyond its concurrency, and `Timeout(d)` gives each request a deadline, interrupts a stalled body read and answers 504 when the handler returns without a response after the deadline.
- `CORS(CORSConfig)` answers preflights and adds the CORS headers for listed origins, including `https://*.example.com` subdomain patterns and an `AllowOrigin` function, with allowed methods and headers, credentials, max age and exposed headers. Header values are computed once, so an admitted request allocates nothing. `CORSConfig.Validate` reports an invalid configuration.
- HTTP client middleware, the counterparts of the `rpc/mw` client interceptors: `ClientMiddleware` and `ChainClient` compose `http.RoundTripper` wrappers; `ClientTimeout` bounds a round trip including its body; `ClientRetry` retries idempotent, replayable requests after transport errors and 429, 502, 503 and 504 responses, honouring `Retry-After` up to `MaxDelay`; `ClientBreaker` keeps a `resil.Breaker` per host that counts transport errors and 5xx responses.

### Changed

- Requires `resil` v0.5.0 and `veto` v0.3.0.

## [ws 0.4.0] - 2026-12-14

### Added

- `ws`: `Conn.WriteMessages` sends a batch of messages of one kind under one write lock and deadline, with one system call where the frames fit its buffers; larger server payloads join the same writev call without a copy. `Conn.RemoteAddr` and `Conn.LocalAddr` return the connection's addresses.

### Changed

- `ws`: an idle `Conn` holds no read or write buffer. Headers are read into a 128-byte field of the connection, the rest of a frame into a pooled buffer returned once its bytes are consumed, and frames are assembled in pooled buffers; `Upgrade` and `Serve` also drop the hijacked `bufio` buffers that `net/http` keeps while the handler runs. A server connection waiting in `ReadMessage` uses about 12.6 KB instead of 24.9 KB, including its goroutine stack.

## [proto 0.3.1] - 2026-12-14

### Fixed

- Requires `rest` v0.2.1, so that a client stream the server rejects no longer makes the next request on the same HTTP/1 connection fail with 499 `CANCELLED`.

## [rest 0.2.1] - 2026-12-14

### Fixed

- A client stream that the server rejects after its whole body arrived no longer spoils the kept-alive HTTP/1 connection, on which the next request failed with 499 `CANCELLED`. When the gateway has to interrupt an upload, it now closes the connection after the response. Affects `rest/v0.2.0`.

## [0.4.0] - 2026-12-14

### Added

- `Domain` declares an API's public errors in one line each: `Domain.Error(code, reason, message)` returns an errs error with the canonical code, the business reason and the public message.
- `TrustProxies` attributes requests from trusted reverse proxies to the client that `X-Forwarded-For` names, by setting the request's `RemoteAddr`.

### Changed

- **Breaking:** `Public` reads `Status`, `errs.Public` and `Reason` from the outermost error of the chain that sets each, so a boundary layer overrides what a lower layer set. Previously the innermost value won. A layer that changes the status should also set `errs.Public`.
- **Breaking:** a valid `Status` other than `OK` takes precedence over the code inferred from a wrapped veto validation error, `http.MaxBytesError`, an error with an `HTTPStatus()` method, or a context error. For example, `errs.Wrap(ctx.Err(), "query", trans.Status(trans.Unavailable))` is now 503, and `errs.Wrap(validationErr, "import row", trans.Status(trans.Internal))` is 500 without field details. `Status(InvalidArgument)` on a validation error keeps the field details. Errors without a `Status`, and errors with a `Problem()` method, are mapped as before. `rpc.Public` and `rpc.HTTPProblem` follow, since they use `Public`.
- `Domain.Error` creates its error with `errs.Sentinel`, so a package-level declaration records no time or stack trace of the program's start-up; wrap it where it is returned.
- `internal/mount` is deprecated and kept only for published `rpc` and `rest` releases that import it.
- Requires `errs` v0.2.0 for `Key.Outer` and `errs.Sentinel`.
- `HandlerFunc` logs an error that becomes a 5xx response with `slog.Default` at level Error, with the response status. Previously only errors after the response had started were logged, so a 500 left no trace. Other errors are logged at level Debug.
- `ReadJSON` reports a value of the wrong type, such as a string for a number field, as a validation error: 400 with a `google.rpc.BadRequest` field violation named after the value's place in the body, as in `items[1].qty must be a number`, without Go type names. Previously the message was "request body is not valid JSON". A failure to read the body now says "request body could not be read". Every returned error keeps the decoder's or reader's error in its chain; previously it was discarded.
- **Breaking:** an error whose `Problem()` method returns nil now maps to Internal. Previously `Public` returned nil, so `WriteError` wrote nothing and the client got an empty 200, and `rpc.Public` reported success. A `Problem` with a status outside 100–999 uses its code's status, or Internal without a valid code, instead of making `WriteError` panic.
- `WriteError` removes `Content-Encoding`, `ETag`, `Last-Modified` and `Cache-Control` before writing the problem, as `http.Error` does, so the problem is not decoded as compressed or cached in place of the success response.
- **Behavior change:** `ReadJSON` returns an error from `Validate` unchanged only when it is a veto validation error, has a valid `Status` or has a `Problem()` method. Any other error becomes `InvalidArgument` with the public message "request is invalid" and wraps the original error. Previously it was returned unchanged, so a plain error such as `errors.New("name is required")` became a 500.
- The response writer that `HandlerFunc` and `Recover` pass to handlers implements `http.Flusher` and `io.ReaderFrom`, so handlers that assert `http.Flusher` stream, and `io.Copy` and `http.ServeContent` keep the server's sendfile path.

## [rpc 0.3.0] - 2026-12-14

### Changed

- Added `mw.Bearer` for unary and streaming clients and `mw.Authorize` for method-level access declarations.
- `mw.Authenticate` bypasses verification for declared public methods and gRPC health methods. It and `mw.Authorize` map an error whose `Forbidden() bool` method returns true, such as `seal.ErrForbidden`, to `PermissionDenied`.
- `mw.Authorize` runs its check on every method that is not public, with no scopes for an empty declaration, so it also stops anonymous callers that `mw.Identify` let through.
- Added `mw.Log`, which writes one record per finished call with its method, code, duration and the unfiltered error, at a level chosen by the code (`mw.CodeLevel` by default).
- Added `mw.MapErrors`, which passes every error a handler returns through one function, so an API translates its domain errors into public ones in one place.
- Added `mw.Identify`, which passes the Authorization value to a function on every method, public ones included, and returns that function's errors unchanged. Use it when public methods still need to know their caller.
- **Breaking:** `Dial` marks every status that no Luminyra endpoint filtered, such as a connection failure or a status from another gRPC server. When a handler returns such an error, `Public` gives a generic message without details, keeps `Canceled`, `DeadlineExceeded` and `Unavailable`, turns `ResourceExhausted` into `Unavailable` and other codes into `Internal`. Previously the downstream message, details and code, including `Unauthenticated`, reached the caller. The error keeps the original status for `status.Code` and logs, and the interceptors in `ClientOptions` see it unchanged. Set `ClientOptions.TrustStatus` to restore the previous behavior for a connection.
- Added `mw.Upstream`, the client middleware that `Dial` installs, for connections made another way. `Upstream` applies its own handling to an error that this middleware marked, so a gateway that uses a `Dial` connection keeps its behavior.
- When a handler returns an `mw.Bearer` token failure or an open-circuit error from `mw.Breaker`, the caller receives a generic `Unavailable` instead of `Unauthenticated` with "obtain bearer token" or "circuit breaker is open" and its `CIRCUIT_OPEN` detail. Locally the errors are unchanged.
- `rpc.Public` and `rpc.HTTPProblem` let a valid `trans.Status` win over a native gRPC status, including a status marked by `Dial`, when the layer that sets it is outside the native status in the chain, as `trans.Public` does. The same error then has the same code for gRPC and HTTP clients. A `trans.Status` inside or below the native status still does not replace it.
- Added `Options.Logger`, which receives the panics that endpoints recover. Previously they went to `slog.Default`. `rest.Server` sets it from `ServerOptions.Logger`.
- `mw.Limit`, `mw.Bulkhead` and `mw.Deadline` leave `grpc.health.v1.Health` methods alone, as `mw.Authenticate` does, so probes are not rejected under load and a health `Watch` is not ended every `DeadlineConfig.Max`.
- **Breaking:** `mw.Timeout` bounds only unary calls. Previously it also ended every stream without a deadline, such as a subscription or a `Watch`, after the timeout. Give a stream a deadline through its context.
- `mw.Breaker` counts a stream as a success once it receives response headers or a message, which releases the half-open probe; until then its final status counts as before. Previously one long-lived probe stream kept every other stream of its method rejected until it ended.
- **Breaking:** `mw.Retry` retries only `Unavailable` by default; `ResourceExhausted`, which reports an overloaded server or an oversized message, is final. `mw.Retry` uses `resil.Retry.Retryable` when it is set and `mw.Breaker` uses `resil.BreakerConfig.IsFailure`; previously both were replaced silently. Circuit rejections stay final. Both panic on an invalid configuration instead of failing every call.
- `mw.Hedge` sends a backup call only after `Unavailable` by default, or as `resil.Hedge.Retryable` decides, so a definite failure such as `NotFound` ends the hedge. Requires a `resil` release with `Hedge.Retryable`.
- `mw.Retry` reports `Canceled` or `DeadlineExceeded` when the call ends with the cause of the caller's context, not only with `ctx.Err()`.
- `mw.Authenticate` and `mw.Authorize` keep the error of the credential check: the returned error wraps it for `errors.Is` and logs while its status message stays generic. An error whose `HTTPStatus()` is 5xx, such as `seal.ErrKeysUnavailable`, or a context error while the call is still live, now maps to `Unavailable` instead of `Unauthenticated`, so clients retry rather than sign out. When the call's own context has ended, its `Canceled` or `DeadlineExceeded` status is returned.
- Error messages of `Dial` and `Endpoint` start with `rpc:` instead of `trans:`.
- **Behavior change:** the validating interceptor treats an error from `Validate` as `trans.ReadJSON` does: a veto validation error, an error with a valid `trans.Status`, a `Problem()` method or a gRPC status is kept; any other error becomes `InvalidArgument` with the message "request is invalid" and wraps the original. Previously such an error passed through `Public` and typically became `Internal`.
- Added `Endpoint.ClaimMount`, which `rest.Mount` uses to mount an endpoint once. rpc no longer imports the root module's `internal/mount`. **Breaking** for module graphs that select this rpc release with `rest` v0.1.x or earlier, which still claims endpoints through `internal/mount`: upgrade `rest` together with `rpc`.
- **Breaking:** `mw.Propagate` no longer selects `x-tenant` by default. Tenant identity comes from the verified token's `tid` claim. Use `mw.Propagate("x-tenant")` to explicitly preserve the prior propagation behavior.

## [rest 0.2.0] - 2026-12-14

### Changed

- Added `Server`, built with `NewServer`, which serves gRPC, the HTTP/JSON gateway and `/livez` and `/readyz` from one set of options, with panic recovery and deadlines on every RPC, HTTP middleware, and one `Instrumentation` for traces and metrics. It has the methods of an srv endpoint, so `srv.Serve` runs it. The server sets the gateway's `RPC`, `Propagate` and `Route` options itself, from `Middleware` and `Instrumentation`, and `NewServer` panics if `ServerOptions.Gateway` sets them.
- Added `ServerOptions.TrustedProxies`, which applies `trans.TrustProxies` before all other HTTP handling.
- A call the gateway makes in-process for an HTTP request has the client's address, from the request's `RemoteAddr`, as its gRPC peer, so interceptors find the browser's address with `peer.FromContext`. Other in-process calls keep `LocalAddr`.
- `Server`'s `/livez` and `/readyz` bypass `HTTPMiddleware` and `Instrumentation.HTTP`, so probes leave no access log records or spans.
- Added `Options.Route`, called with each matched request and its binding's path template, so HTTP spans and metrics can be named after the route. Pass `telemetry.SetHTTPRoute` from `obs/telemetry`.
- Fixed: when a stream interceptor rejected an in-process server-streaming call before the handler read the request, such as `mw.Authenticate` returning `Unauthenticated`, the HTTP and SSE bindings answered 500. The request send no longer fails once the handler has finished, as in grpc-go, so the client receives the interceptor's status, here 401. Client-streaming and bidirectional calls are unchanged.
- Fixed: a `Grpc-Timeout: 0n` (or any zero) request header removed `Options.UnaryTimeout` from the call instead of expiring it at once, as gRPC does. The call now answers 504.
- `Options.UnaryTimeout`, and the `Grpc-Timeout` header of unary and server-streaming bindings, also bound reading the request body: a client still sending the body when the call's context ends gets 408. Previously a stalled upload held the handler until the client sent more or disconnected.
- When a client-streaming RPC returns before the upload ends, the gateway stops reading the request body and answers with the RPC's status or response at once. Previously it waited for the client's next line or the end of the body. This needs a `ResponseWriter` that supports read deadlines, as net/http's does.
- Added `ServerOptions.IdleTimeout`, which closes keep-alive HTTP connections that wait longer for their next request. Zero means 2 minutes; previously idle connections stayed open indefinitely.
- A forwarded request header, such as `Authorization`, whose value has a byte outside printable ASCII is rejected with 400 before the RPC. Previously a remote `Options.Conn` failed the call with 500 and in-process calls passed the value on.
- Query parameters for message fields ignore unknown JSON fields, as the request body does. Previously they answered 400.
- A `Body` field accepts exactly one JSON value. Previously a body such as `"p","other":"x"` was accepted as `"p"`.
- **Breaking:** a single-segment path variable no longer matches an empty segment, so `GET /v1/items/` is 404 for `/v1/items/{id}` instead of calling the RPC with an empty `id`. Routes `/` and `/{id}` no longer conflict. Deep wildcards (`**`) are unchanged.
- **Breaking:** `Register` rejects a path variable that names a repeated or map field, which no request could bind, and a `WebSocket` path with variables, which were silently ignored.
- **Breaking:** overlapping bindings of one HTTP method may now coexist when one is more specific, that is, matches only a subset of the other's paths: `GET /users/me` with `GET /users/{id}`, or `GET /v1/items/{id}` with `GET /v1/{name=**}`. The most specific matching binding handles a request, whatever the order of registration: a literal segment wins over a variable and a single-segment variable over a deep one. `Register` still rejects bindings that match a common path with neither more specific, such as `/jobs/{id}/logs` and `/jobs/current/{part}`, and bindings that match the same paths. Previously any overlap was rejected.
- **Breaking:** a binding without a custom verb no longer matches a path whose last segment ends with the verb of a registered binding, as `google.api.http` specifies. With `POST /v1/items/{id}:cancel` and `DELETE /v1/items/{id}`, `DELETE /v1/items/abc:cancel` now answers 405 instead of calling Delete with `id` `abc:cancel`. A suffix that no binding declares stays part of the value. A binding with a verb and one without never conflict.
- **Breaking:** `Register` rejects a path variable bound to a message field other than a well-known type whose JSON form is one value, such as `google.protobuf.Timestamp` or a wrapper type. Added `route.CheckPathField`, the rule that `Register` and `protoc-gen-go-trans` share, and `route.Template.Covers`, `Conflicts` and `Verb` and `route.Path.HasVerb`.
- Added `Options.ResponseHeaders`, which copies the listed response metadata, set by a handler with `grpc.SetHeader` or, on an error, `grpc.SetTrailer`, to the HTTP response of `Unary`, `ServerStream` and `ClientStream` bindings, such as `Location`, `ETag` or `Set-Cookie`. Nil copies none, as before. Reserved, connection-level and framing headers are rejected.
- The gateway logs every error it answers with, through `Gateway.WriteError` or as the last line of a started server stream, with the logger of `Options.RPC` (`ServerOptions.Logger` for `Server`, `slog.Default` when nil): at level Error for a 5xx status and Debug otherwise, as `trans.HandlerFunc` does. A record holds the method, the binding's path template, the status and the error, never the request body or headers.
- `Mount` claims the endpoint with `rpc.Endpoint.ClaimMount` instead of the root module's `internal/mount`; requires the matching `rpc` release.
- **Breaking:** error messages start with `rest:` instead of `trans:`.

## [proto 0.3.0] - 2026-12-14

### Changed

- Added `trans/v1/access.proto` and the `(trans.v1.access)` method option for public, authenticated, and scope-restricted methods.
- Access compatibility tests require `rpc` v0.3.0.
- `protoc-gen-go-trans` reports routes of one file that conflict with the same HTTP method, as `Register` would, naming both RPCs, instead of generating code whose registration fails at startup. Routes in different files are still checked by `Register`.
- `protoc-gen-go-trans` rejects a `custom` HTTP pattern whose `kind` is `*` or not uppercase. Previously it generated routes that never matched.
- `trans.v1.sse` accepts the path templates that `rest.SSE` does, such as `/orders/{id}:watch`, `{name=shelves/*}` and wildcards, as long as each variable is a scalar request field, and `resume_field` may be a dotted path. `trans.v1.ws` paths stay static.
- The check for conflicting routes within one file uses `route.Template.Conflicts`, the rule of `rest.Gateway.Register`, so a more specific route, such as `GET /orders/current` next to `GET /orders/{id}`, and a route with a custom verb next to one without, no longer fail generation.
- Path fields are checked with `route.CheckPathField`, as `rest` checks them at registration: well-known value types such as `google.protobuf.Timestamp` are now accepted, and the errors name the rule.
- **Breaking:** generated `Register<Service>Trans` functions report a nil implementation as `rest: nil implementation for <service>` instead of `trans: ...`. Regenerate committed code.

## [ws 0.3.0] - 2026-12-14

### Changed

- **Breaking:** the default origin check compares only the host and port of `Origin` with the request's, no longer the scheme, so an `https://` page reaches a server behind a proxy that terminates TLS. Previously such same-host browsers got 403. An `Origin` whose scheme is neither `http` nor `https` is still rejected.
- **Breaking:** a frame whose payload length is not minimally encoded, or a control frame that uses an extended length, fails the connection with 1002, as RFC 6455 section 5.2 requires. This applies to `Conn` on both sides. Previously such frames were accepted.
- Fixed: a panic in `open` or in a `Stream`'s `Send`, `Recv`, `CloseSend` or `Binary` crashed the process, since they run on goroutines that HTTP middleware cannot recover. The session now closes with 1011, and `Server.Logger` records the panic with its stack.
- `Server.Logger` records sessions that end with a code other than 1000, 1001 or the client's own close: with level Error and the cause for 1011, and with level Info for the codes caused by the client, such as 1002, 1008 or 1009. Previously the cause of a failed session was not recorded.
- Messages a client sends while `open` runs wait for the stream to open without `QueueWait`, so a client that sends a burst right after connecting is no longer closed with 1013.
- When the peer closes or resets the TCP connection without a close frame, the stream's context is canceled with an internal cause instead of `io.EOF`, so upstream does not mistake it for a normal end, and the session is not logged as failed.
- After the upgrade, the session reads from the connection directly instead of through the hijacked reader, so a peer that goes away no longer cancels the request context before the session records why it ended.
- A `ws.CloseCoder` error from `open`, `Send` or `Recv` closes the session with its code when that is 1007, 1008, 1011, 1013 or an application code from 4000 to 4999. Previously only 1007 was honored and other codes closed with 1011.
- Added `Server.Upgrade`, which completes the handshake and returns the `*Conn` to a handler that exchanges messages itself. It applies the server's origin check, subprotocol selection, message limit, write timeout and pings, answers close frames, and counts as a session until closed: `Drain` sends it a going-away close and `Shutdown` closes it when its context expires. A rejected handshake has its problem details written and returns an error with an `HTTPStatus()` method.
- Added `Server.NoHalfClose`. When set, `Serve` passes an empty text message to `Send` like any other message instead of calling `CloseSend`. The default is unchanged.
- Added `Server.Subprotocols` and `Subprotocol(ctx)`. The handshake selects the first listed subprotocol that the client offers, and sends no `Sec-WebSocket-Protocol` header when none matches (RFC 6455 section 4.2.2). A `Sec-WebSocket-Protocol` response header set before `Serve` still takes precedence when the client offered it. `Serve`'s open callback reads the selection with `Subprotocol(ctx)`; after `Upgrade`, `Conn.Subprotocol` returns it.
- Added `CloseReasoner`, a `CloseCoder` with a `WebSocketCloseReason() string` method that sets the close frame's reason for an accepted code. A reason longer than 123 bytes is cut at a UTF-8 character boundary; one that is not valid UTF-8 keeps the generic reason.
- Added `AllowOrigins`, a `CheckOrigin` policy for a list of origins that compares host and port as the default policy does.

## [sse 0.2.0] - 2026-12-14

### Changed

- With a nil `onError`, an error before the response starts that has an `HTTPStatus() int` method returning a 4xx or 5xx status responds with that status and the matching code, a subscription canceled by `Shutdown` or by the client before it started with 503, and other errors with 500. `Server.Logger` records the errors that respond with a 5xx status. Previously every such error was an unlogged 500.
- A `ResponseWriter` that does not support write deadlines, such as `httptest.ResponseRecorder` or a middleware wrapper without `Unwrap`, streams without a deadline per frame. Previously the subscription failed with 500.
- After a stream that started, `Serve` leaves a write deadline of `WriteTimeout` for the writes net/http makes after it returns, such as the final chunk. Previously the last frame cleared every deadline, including `http.Server.WriteTimeout`.
- The response sets `X-Accel-Buffering: no`, so nginx forwards events and heartbeats without buffering them.
- Added `Server.ServeEvents` with `Event`, whose `Type` sets the `event` field, so a stream can end with an event such as `done` after which the page closes its `EventSource`. `Serve` is unchanged.
- Added `Server.Retry`, sent as the `retry` field before the first frame so that browsers wait that long before reconnecting.

## [rest 0.1.2] - 2026-12-10

Released as `rest/v0.1.2`.

### Changed

- Requires `rpc` v0.2.0, so gateway requests are validated and invalid ones return 400 with `google.rpc.BadRequest` details.
- Added tests for validation details through unary and client-streaming HTTP bindings.

## [rpc 0.2.0] - 2026-12-10

Released as `rpc/v0.2.0`.

### Added

- Server interceptors call `Validate() error` on unary requests and on each received stream message, after the application interceptors.
- A `veto` validation error becomes `InvalidArgument` with one `google.rpc.BadRequest` detail. Other errors from `Validate` pass through the existing public error filter.
- Requires `trans` v0.3.0.

## [0.3.0] - 2026-12-10

### Added

- `Public` maps a `veto` validation error to HTTP 400 with `google.rpc.BadRequest` field details. The root module now depends on `veto`, which uses only the standard library.

### Changed

- `ReadJSON` calls the destination's `Validate() error` method after successful decoding and returns its error unchanged.

## [rest 0.1.1] - 2026-12-09

Released as `rest/v0.1.1`.

### Changed

- `rest.Mount` allows one call per endpoint. A second call panics even after gateway shutdown.
- The gateway handles gRPC detail encoding failures directly when writing errors. Custom JSON bodies and the default problem fallback retain their wire behavior.

## [rpc 0.1.1] - 2026-12-09

Released as `rpc/v0.1.1`.

### Changed

- An endpoint records its gateway mount, so `rest.Mount` can reject a second mount.
- Requires `trans` v0.2.1.

## [0.2.1] - 2026-12-09

### Added

- An internal mount record shared by `rpc` endpoints and `rest` gateways.

## [proto 0.2.0] - 2026-12-09

Released as `proto/v0.2.0`.

### Changed

- Generated registrations use `rest.Gateway` and the generator validates routes with `rest/route`. Existing annotations, registration function names and file suffixes are preserved.

## [rest 0.1.0] - 2026-12-09

Released as `rest/v0.1.0`.

### Added

- Mount one gateway per RPC endpoint or configure a connection to a separate backend. `Register` rejects services already installed on the endpoint, including through another gateway. Supports HTTP/JSON, raw bodies, HTTP streams, SSE and WebSockets.
- Moved the path-template parser to `rest/route`.

## [rpc 0.1.0] - 2026-12-09

Released as `rpc/v0.1.0`.

### Added

- Native endpoints, health, discovery, TLS, load balancing, error filtering, stats handlers and interceptor chains.
- `HTTPProblem` returns a mapped HTTP problem and any gRPC detail encoding error to callers that render their own response.
- `rpc/mw` provides server and client middleware, including metadata propagation, authentication, time limits, load shedding and contract-aware retries.

## [0.2.0] - 2026-12-09

Released as `v0.2.0` and `ws/v0.2.0`. The `rpc`, `rest` and `proto` modules are released separately.

### Changed

- Use coll internally for resolver endpoints, route fields and forwarding keys.
- Breaking split into plain HTTP and shared errors in `trans`, native gRPC in `trans/rpc`, and transcoding in `trans/rest`. The root module uses the standard library and errs.
- `ws`: implements RFC 6455 with the standard library and no longer requires gorilla/websocket or golang.org/x/net. `Server` keeps its API and behavior, with two exceptions. A client's close code other than 1000 or 1001 is now echoed instead of answered with 1011. The 101 response also clears deadlines that the `http.Server` left on the hijacked connection. Protocol violations still close with 1002.

### Added

- `Code` and `Problem` for canonical status and public error responses.
- `HandlerFunc`, `ReadJSON`, `WriteJSON`, `WriteError`, `Chain` and `Recover` for plain HTTP services.
- `ws`: `Dialer`, `Conn`, `MessageType`, `CloseError` and the close code constants form a minimal client for tests and Go programs. Client mask keys come from `crypto/rand`.
- `make autobahn` runs the Autobahn conformance suite against the `ws` server and client in Docker.

### Migration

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
