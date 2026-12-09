package rpc

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/luminyra/errs"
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

func recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	if p := errs.Recover(func() { resp, err = handler(ctx, req) }); p != nil {
		return nil, handlerPanic(ctx, info.FullMethod, p)
	}
	return resp, err
}

func recoverStream(impl any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	if p := errs.Recover(func() { err = handler(impl, stream) }); p != nil {
		return handlerPanic(stream.Context(), info.FullMethod, p)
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
		return validator.Validate()
	}
	return nil
}

// handlerPanic logs a recovered handler panic and hides it from the client.
// p comes from errs.Recover, so logging it records the stack of the panic.
func handlerPanic(ctx context.Context, method string, p error) error {
	slog.Default().LogAttrs(ctx, slog.LevelError, "grpc handler panic",
		slog.String("method", method), slog.Any("panic", p))
	return status.Error(codes.Internal, http.StatusText(http.StatusInternalServerError))
}
