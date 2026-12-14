// Package rest serves gRPC services as HTTP/JSON from one Protobuf contract.
//
// Annotate RPCs and generate their browser bindings with protoc-gen-go-trans.
// Register those bindings with a [Gateway] and serve it with net/http. Use
// [Mount] once per endpoint to share its RPC interceptors and stats handlers,
// or use [New] with [Options.Conn] to reach a remote server. SSE and WebSocket
// bindings work with the trans/sse and trans/ws adapters.
//
// A gateway that fronts services it was not compiled with builds their
// bindings at run time from descriptors with [DynamicService], from a
// descriptor set or from server reflection ([ReflectFiles]), and swaps them
// on reload with [Gateway.Replace] and [Gateway.ReplaceAll]. Set
// [Options.GRPCWeb] to serve gRPC-Web clients as well. [Server] serves
// HTTP/1, HTTP/2 over TLS and h2c.
package rest
