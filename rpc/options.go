package rpc

import (
	"context"
	"log/slog"
	"slices"

	"github.com/luminyra/trans"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
)

// Options are the server behaviors shared by native and in-process calls.
type Options struct {
	// Translator, when set, answers errors in the language of each call's
	// accept-language metadata, as [LocalizeError] does: those of the
	// handler, of request validation, of the interceptors below and of a
	// recovered panic. The trans/rest gateway on these options also answers
	// its own HTTP errors in the request's language. A bundle of
	// github.com/luminyra/glot is a Translator.
	Translator         trans.Translator
	UnaryInterceptors  []grpc.UnaryServerInterceptor
	StreamInterceptors []grpc.StreamServerInterceptor
	StatsHandlers      []stats.Handler
	// Logger receives recovered panics with their stacks. Nil means
	// slog.Default.
	Logger *slog.Logger
}

// ServerOptions returns the options that give a gRPC server the behavior of
// in-process calls: errors filtered with [Public], a panicking handler
// recovered by failing only its RPC with codes.Internal (the panic and stack
// are logged with o.Logger), then the interceptors and stats handlers in
// o. The last interceptor calls Validate() error on requests that implement
// it, including each received stream message. A Validate error that is not
// a veto validation error and has no valid trans.Status, Problem method or
// gRPC status becomes InvalidArgument with the public message "request is
// invalid", as with trans.ReadJSON. [NewEndpoint] applies
// these options; use ServerOptions with a server created
// another way, such as grpc.NewServer, so native and in-process calls agree.
func (o Options) ServerOptions() []grpc.ServerOption {
	opts := []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(o.unaryInterceptors()...),
		grpc.ChainStreamInterceptor(o.streamInterceptors()...),
	}
	for _, h := range o.StatsHandlers {
		opts = append(opts, grpc.StatsHandler(h))
	}
	return opts
}

// Interceptors returns the two server interceptor chains for callers that
// dispatch handlers without a grpc.Server. Both validate requests and stream
// messages after the interceptors in o have run.
func (o Options) Interceptors() (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	return chainUnary(o.unaryInterceptors()), chainStream(o.streamInterceptors())
}

func (o Options) unaryInterceptors() []grpc.UnaryServerInterceptor {
	r := recoverer{o.Logger}
	chain := []grpc.UnaryServerInterceptor{publicUnary}
	if o.Translator != nil {
		// Outside recovery and the caller's interceptors, to see all their errors.
		chain = append(chain, localizer{o.Translator, o.Logger}.unary)
	}
	return append(append(append(chain, r.unary), o.UnaryInterceptors...), validateUnary)
}

func (o Options) streamInterceptors() []grpc.StreamServerInterceptor {
	r := recoverer{o.Logger}
	chain := []grpc.StreamServerInterceptor{publicStream}
	if o.Translator != nil {
		chain = append(chain, localizer{o.Translator, o.Logger}.stream)
	}
	return append(append(append(chain, r.stream), o.StreamInterceptors...), validateStream)
}

func chainUnary(interceptors []grpc.UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		next := handler
		for _, interceptor := range slices.Backward(interceptors) {
			inner := next
			next = func(ctx context.Context, req any) (any, error) { return interceptor(ctx, req, info, inner) }
		}
		return next(ctx, req)
	}
}

func chainStream(interceptors []grpc.StreamServerInterceptor) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		next := handler
		for _, interceptor := range slices.Backward(interceptors) {
			inner := next
			next = func(srv any, ss grpc.ServerStream) error { return interceptor(srv, ss, info, inner) }
		}
		return next(srv, ss)
	}
}
