package mw_test

import (
	"context"
	"net"
	"net/netip"
	"testing"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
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

func BenchmarkLimitKeyed(b *testing.B) {
	l, err := resil.NewKeyedLimiter(resil.LimiterConfig{Rate: 1e9}, 1024)
	if err != nil {
		b.Fatal(err)
	}
	in := mw.LimitKeyed(l, nil).Unary
	ctx := peer.NewContext(b.Context(), &peer.Peer{Addr: net.TCPAddrFromAddrPort(netip.MustParseAddrPort("192.0.2.1:4242"))})
	info := &grpc.UnaryServerInfo{FullMethod: "/orders.v1.OrderService/GetOrder"}
	handle := func(context.Context, any) (any, error) { return nil, nil }
	for b.Loop() {
		if _, err := in(ctx, nil, info, handle); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCapacity measures the two middlewares with one limit for all callers.
func BenchmarkCapacity(b *testing.B) {
	l, err := resil.NewLimiter(resil.LimiterConfig{Rate: 1e9, Burst: 1 << 30})
	if err != nil {
		b.Fatal(err)
	}
	bulkhead, err := resil.NewBulkhead(resil.BulkheadConfig{MaxConcurrent: 1})
	if err != nil {
		b.Fatal(err)
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/orders.v1.OrderService/GetOrder"}
	handle := func(context.Context, any) (any, error) { return nil, nil }
	for name, m := range map[string]mw.Server{"Limit": mw.Limit(l), "Bulkhead": mw.Bulkhead(bulkhead)} {
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				if _, err := m.Unary(b.Context(), nil, info, handle); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
