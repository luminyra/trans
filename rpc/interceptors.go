package rpc

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
	"github.com/luminyra/veto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// The interceptors filter errors and mark them so the gateway may show their messages.
func publicUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	resp, err := handler(ctx, req)
	return resp, markPublic(err, func(md metadata.MD) { _ = grpc.SetTrailer(ctx, md) })
}
func publicStream(impl any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return markPublic(handler(impl, stream), stream.SetTrailer)
}

// recoverer fails only the RPC of a panicking handler or interceptor, and
// logs the panic with logger.
type recoverer struct{ logger *slog.Logger }

func (r recoverer) unary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	if p := errs.Recover(func() { resp, err = handler(ctx, req) }); p != nil {
		return nil, r.handlerPanic(ctx, info.FullMethod, p)
	}
	return resp, err
}

func (r recoverer) stream(impl any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	if p := errs.Recover(func() { err = handler(impl, stream) }); p != nil {
		return r.handlerPanic(stream.Context(), info.FullMethod, p)
	}
	return err
}

func validateUnary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	if err := validate(req); err != nil {
		return nil, err
	}
	return handler(ctx, req)
}

func validateStream(impl any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return handler(impl, validatingStream{stream})
}

type validatingStream struct{ grpc.ServerStream }

func (s validatingStream) RecvMsg(msg any) error {
	if err := s.ServerStream.RecvMsg(msg); err != nil {
		return err
	}
	return validate(msg)
}

func validate(msg any) error {
	if validator, ok := msg.(interface{ Validate() error }); ok {
		return validationError(validator.Validate())
	}
	return nil
}

// validationError returns err from Validate as it is when it says how the
// client should see it: a veto validation error, a valid explicit
// trans.Status, a Problem method or a gRPC status. Any other error becomes
// InvalidArgument with a fixed public message and keeps err as its cause,
// as trans.ReadJSON does.
func validationError(err error) error {
	if err == nil {
		return nil
	}
	if v, ok := errors.AsType[*veto.Error](err); ok && v != nil {
		return err
	}
	if code, ok := statusKey.Outer(err); ok && code > trans.OK && code <= trans.Unauthenticated {
		return err
	}
	if _, ok := errors.AsType[interface {
		error
		Problem() *trans.Problem
	}](err); ok {
		return err
	}
	if _, ok := errors.AsType[grpcStatus](err); ok {
		return err
	}
	return errs.Wrap(err, "validate request", trans.Status(trans.InvalidArgument), errs.Public.Attr("request is invalid"))
}

// handlerPanic logs a recovered handler panic and hides it from the client.
// p comes from errs.Recover, so logging it records the stack of the panic.
func (r recoverer) handlerPanic(ctx context.Context, method string, p error) error {
	logger := r.logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.LogAttrs(ctx, slog.LevelError, "grpc handler panic",
		slog.String("method", method), slog.Any("panic", p))
	return status.Error(codes.Internal, http.StatusText(http.StatusInternalServerError))
}
