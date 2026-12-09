package mw_test

import (
	"context"
	"testing"

	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

func BenchmarkUnaryMetadata(b *testing.B) {
	in := mw.Propagate("traceparent").Unary
	out := mw.PropagateOutgoing().Unary
	const method = "/orders.v1.OrderService/GetOrder"
	ctx := metadata.NewIncomingContext(b.Context(), metadata.Pairs("x-request-id", "request-1", "x-tenant", "shop", "traceparent", "trace"))
	info := &grpc.UnaryServerInfo{FullMethod: method}
	invoke := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { return nil }
	handle := func(ctx context.Context, req any) (any, error) {
		return nil, out(ctx, method, req, nil, nil, invoke)
	}
	for b.Loop() {
		if _, err := in(ctx, nil, info, handle); err != nil {
			b.Fatal(err)
		}
	}
}
