// Package rest serves gRPC services as HTTP/JSON from one Protobuf contract.
//
// Annotate RPCs and generate their browser bindings with protoc-gen-go-trans.
// Register those bindings with a [Gateway] and serve it with net/http. Use
// [Mount] once per endpoint to share its RPC interceptors and stats handlers,
// or use [New] with [Options.Conn] to reach a remote server. SSE and WebSocket
// bindings work with the trans/sse and trans/ws adapters.
package rest
