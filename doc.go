// Package trans serves gRPC services to browsers from one Protobuf contract.
// A service is registered once and answers native gRPC, HTTP/JSON,
// Server-Sent Events and WebSocket calls with the same implementation. It
// requires Go 1.27 or later.
//
// The SSE and WebSocket servers live in the separate modules
// github.com/luminyra/trans/sse and github.com/luminyra/trans/ws, which the
// gateway accepts through [SSEServer] and [WebSocketServer]. Neither depends
// on gRPC or Protobuf, so they also serve streams from ordinary net/http
// handlers.
//
// # Registration
//
// [NewEndpoint] creates the native gRPC server and [Endpoint.Gateway] returns
// the [Gateway] that registers services on it with the same [Options].
// [NewGateway] creates a gateway for a server created another way, or with
// no server at all, for example to front a remote server at [Options.Conn].
// The Register<Service>Trans function that protoc-gen-go-trans generates
// passes a [Service] with its [Binding] values to [Gateway.Register], which
// checks every route and installs the service only when all checks pass.
// The gateway implements [net/http.Handler].
//
// # Streams and raw bodies
//
// [ServerStream] answers a server-streaming RPC as newline-delimited JSON and
// [ClientStream] reads a client-streaming RPC from it. A request or response
// that is a google.api.HttpBody carries the raw HTTP body and its media type
// instead of JSON, including uploads and downloads in many messages.
// WebSocket clients that offer [ProtobufSubprotocol] exchange binary
// Protobuf messages instead of ProtoJSON.
//
// # In-process calls
//
// Unless [Options.Conn] is set, browser requests call the registered
// implementations in the same process, without a socket or protobuf
// encoding. The interceptors and stats handlers in [Options] apply to these
// calls as they do to native ones.
//
// # Errors
//
// Before a response starts, the gateway writes HTTP errors as RFC 9457
// problem details, or as the JSON body Options.ErrorBody returns; handlers
// around the gateway can use [Gateway.WriteError] for the same format.
// [Endpoint] and in-process calls pass handler errors through [PublicError],
// so a status from status.Error, or an errs error with a [Status] attribute,
// keeps its code and public message, and any other error becomes a generic
// one. Messages from servers that are not an Endpoint are replaced with
// generic ones as well. Attach [Reason] to an errs error to share one
// business reason between the gRPC ErrorInfo detail and the HTTP Problem
// Details type.
//
// # Shutdown
//
// [Gateway.Shutdown] rejects new requests, drains the SSE and WebSocket
// servers, ends HTTP server streams and waits for requests in progress.
// [Endpoint] stops the native server. Both implement
// Shutdown(context.Context) error.
package trans
