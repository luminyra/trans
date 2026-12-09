// Package rpc serves and dials gRPC services with Luminyra's error filter, health and discovery.
//
// An [Endpoint] provides aggregate readiness and graceful shutdown. Register
// native services on its [Endpoint.Server] before starting it. [Dial] accepts
// per-connection discovery, load balancing, TLS, interceptors and stats
// handlers. [Public] maps shared transport errors to statuses and ErrorInfo.
package rpc
