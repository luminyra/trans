// Package mw provides composable unary and streaming gRPC middleware for
// Luminyra endpoints, gateways and client connections.
package mw

import (
	"context"

	"google.golang.org/grpc"
)

// Server groups the unary and streaming interceptors of a server middleware.
type Server struct {
	// Unary wraps unary RPC handlers.
	Unary grpc.UnaryServerInterceptor
	// Stream wraps streaming RPC handlers, or is nil for unary-only middleware.
	Stream grpc.StreamServerInterceptor
}

// Client groups the unary and streaming interceptors of a client middleware.
type Client struct {
	// Unary wraps unary RPC invocation.
	Unary grpc.UnaryClientInterceptor
	// Stream wraps stream creation, or is nil for unary-only middleware.
	Stream grpc.StreamClientInterceptor
}

// ServerChain expands middleware in outermost-first order for trans.Options.
func ServerChain(s ...Server) ([]grpc.UnaryServerInterceptor, []grpc.StreamServerInterceptor) {
	var unary []grpc.UnaryServerInterceptor
	var stream []grpc.StreamServerInterceptor
	for _, m := range s {
		if m.Unary != nil {
			unary = append(unary, m.Unary)
		}
		if m.Stream != nil {
			stream = append(stream, m.Stream)
		}
	}
	return unary, stream
}

// ClientChain expands middleware in outermost-first order for trans.ClientOptions.
func ClientChain(c ...Client) ([]grpc.UnaryClientInterceptor, []grpc.StreamClientInterceptor) {
	var unary []grpc.UnaryClientInterceptor
	var stream []grpc.StreamClientInterceptor
	for _, m := range c {
		if m.Unary != nil {
			unary = append(unary, m.Unary)
		}
		if m.Stream != nil {
			stream = append(stream, m.Stream)
		}
	}
	return unary, stream
}

type contextStream struct {
	// ServerStream forwards streaming operations to the original server stream.
	grpc.ServerStream
	ctx context.Context
}

// Context returns the context selected by the server middleware.
func (s contextStream) Context() context.Context { return s.ctx }

// wrapServer shares a middleware's behavior between the two handler signatures.
func wrapServer(call func(ctx context.Context, method string, stream bool, next func(context.Context) error) error) Server {
	return Server{
		Unary: func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
			err = call(ctx, info.FullMethod, false, func(ctx context.Context) error {
				var handlerErr error
				resp, handlerErr = handler(ctx, req)
				return handlerErr
			})
			return resp, err
		},
		Stream: func(impl any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			return call(ss.Context(), info.FullMethod, true, func(ctx context.Context) error {
				return handler(impl, contextStream{ServerStream: ss, ctx: ctx})
			})
		},
	}
}
