// Package outbound marks the statuses of outgoing RPCs that no Luminyra
// endpoint filtered, so that the public error filter can hide them.
package outbound

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// PublicKey is the trailer key with which a Luminyra endpoint marks a status
// it has filtered. It is part of the wire protocol.
const PublicKey = "trans-public-status"

// Error is the failure of an outgoing RPC whose status is not public. Locally
// it reports the status of Err; the public filter replaces it with a generic one.
type Error struct {
	Err error
	// Public is the code shown to remote callers. OK derives it from Err.
	Public codes.Code
}

func (e Error) Error() string { return e.Err.Error() }
func (e Error) Unwrap() error { return e.Err }

// GRPCStatus returns the original status, so local checks see its code.
func (e Error) GRPCStatus() *status.Status { return status.Convert(e.Err) }

// Wrap marks err private unless trailer carries the public marker. It leaves
// an error that is already marked unchanged.
func Wrap(err error, trailer metadata.MD) error {
	if err == nil || len(trailer.Get(PublicKey)) > 0 {
		return err
	}
	if _, ok := err.(Error); ok {
		return err
	}
	return Error{Err: err}
}

// Unary marks the status of a unary call with its trailer. Output options
// supplied by the caller still receive the trailer.
func Unary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	var trailer metadata.MD
	err := invoke(ctx, method, req, reply, cc, append(opts[:len(opts):len(opts)], grpc.Trailer(&trailer))...)
	return Wrap(err, trailer)
}

// Stream marks the final status of a stream with its trailer. Other stream
// errors come from the client and are always marked.
func Stream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	s, err := streamer(ctx, desc, cc, method, opts...)
	if err != nil {
		return nil, Wrap(err, nil)
	}
	return clientStream{s}, nil
}

type clientStream struct{ grpc.ClientStream }

// Header marks a failure to read the response headers.
func (s clientStream) Header() (metadata.MD, error) {
	md, err := s.ClientStream.Header()
	return md, Wrap(err, nil)
}

// SendMsg marks a local send failure. io.EOF means the status awaits RecvMsg.
func (s clientStream) SendMsg(m any) error {
	err := s.ClientStream.SendMsg(m)
	if errors.Is(err, io.EOF) {
		return err
	}
	return Wrap(err, nil)
}

// RecvMsg marks the final status with the trailer that accompanied it.
func (s clientStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	return Wrap(err, s.Trailer())
}
