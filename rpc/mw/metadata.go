package mw

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"slices"
	"time"

	"github.com/luminyra/trans/rpc/internal/outbound"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type propagationKey struct{}

func requestID() string {
	var id [16]byte
	rand.Read(id[:])
	// Encode the entire timestamp from one clock reading.
	ms := uint64(time.Now().UnixMilli())
	binary.BigEndian.PutUint32(id[:4], uint32(ms>>16))
	binary.BigEndian.PutUint16(id[4:6], uint16(ms))
	id[6] = id[6]&15 | 0x70
	id[8] = id[8]&63 | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}

// Propagate selects incoming metadata for downstream calls. It always selects
// x-request-id, generating a UUIDv7 when the request ID is empty. It selects
// other keys only when the caller lists them.
// Log attribute providers can read the values with metadata.ValueFromIncomingContext.
func Propagate(keys ...string) Server {
	selected := append(slices.Clone(keys), "x-request-id")
	return wrapServer(func(ctx context.Context, _ string, _ bool, next func(context.Context) error) error {
		incoming, _ := metadata.FromIncomingContext(ctx)
		if incoming == nil {
			incoming = metadata.MD{}
		}
		if ids := incoming.Get("x-request-id"); len(ids) == 0 || ids[0] == "" {
			incoming.Set("x-request-id", requestID())
			ctx = metadata.NewIncomingContext(ctx, incoming)
		}
		fields := metadata.MD{}
		for _, key := range selected {
			if values := incoming.Get(key); len(values) > 0 {
				fields.Set(key, values...)
			}
		}
		return next(context.WithValue(ctx, propagationKey{}, fields))
	})
}

// Bearer replaces the authorization metadata on outgoing unary and streaming
// RPCs with a bearer token from src. Token acquisition failures return
// Unauthenticated and wrap the error from src. They are failures of this
// client, so rpc.Public reports them as Unavailable without the message
// when a handler returns them. The token is plaintext metadata, so use TLS
// or an encrypted service mesh in production.
func Bearer(src interface {
	Token(context.Context) (string, error)
}) Client {
	authorize := func(ctx context.Context) (context.Context, error) {
		token, err := src.Token(ctx)
		if err != nil {
			return ctx, outbound.Error{Err: bearerError{cause: err}, Public: codes.Unavailable}
		}
		md, _ := metadata.FromOutgoingContext(ctx)
		if md == nil {
			md = metadata.MD{}
		}
		md.Set("authorization", "Bearer "+token)
		return metadata.NewOutgoingContext(ctx, md), nil
	}
	return Client{
		Unary: func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			ctx, err := authorize(ctx)
			if err != nil {
				return err
			}
			return invoke(ctx, method, req, reply, cc, opts...)
		},
		Stream: func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			ctx, err := authorize(ctx)
			if err != nil {
				return nil, err
			}
			return streamer(ctx, desc, cc, method, opts...)
		},
	}
}

type bearerError struct{ cause error }

func (e bearerError) Error() string { return "obtain bearer token" }
func (e bearerError) Unwrap() error { return e.cause }
func (e bearerError) GRPCStatus() *status.Status {
	return status.New(codes.Unauthenticated, e.Error())
}

// PropagateOutgoing copies the metadata selected by Propagate to outgoing RPCs.
// Existing unrelated outgoing metadata is preserved.
func PropagateOutgoing() Client {
	outgoing := func(ctx context.Context) context.Context {
		fields, _ := ctx.Value(propagationKey{}).(metadata.MD)
		if len(fields) == 0 {
			return ctx
		}
		md, _ := metadata.FromOutgoingContext(ctx)
		if md == nil {
			md = metadata.MD{}
		}
		for k, v := range fields {
			md.Set(k, v...)
		}
		return metadata.NewOutgoingContext(ctx, md)
	}
	return Client{
		Unary: func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return invoke(outgoing(ctx), method, req, reply, cc, opts...)
		},
		Stream: func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return streamer(outgoing(ctx), desc, cc, method, opts...)
		},
	}
}
