package mw_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/internal/mwtest"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// ordersBackend serves mwtest.v1.Orders/Get with a server that is not a
// Luminyra endpoint, so its statuses carry no public marker.
func ordersBackend(t *testing.T, calls *atomic.Int32, fail error, opts ...grpc.ServerOption) func(context.Context, string) (net.Conn, error) {
	t.Helper()
	listener := bufconn.Listen(64 << 10)
	s := grpc.NewServer(opts...)
	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: "mwtest.v1.Orders",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Get",
			Handler: func(impl any, ctx context.Context, decode func(any) error, intercept grpc.UnaryServerInterceptor) (any, error) {
				in := new(mwtest.Order)
				if err := decode(in); err != nil {
					return nil, err
				}
				handler := func(context.Context, any) (any, error) { calls.Add(1); return nil, fail }
				if intercept == nil {
					return handler(ctx, in)
				}
				return intercept(ctx, in, &grpc.UnaryServerInfo{Server: impl, FullMethod: method}, handler)
			},
		}},
	}, struct{}{})
	go func() { _ = s.Serve(listener) }()
	t.Cleanup(func() {
		s.Stop()
		_ = listener.Close()
	})
	return func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }
}

func dialOrders(t *testing.T, dial func(context.Context, string) (net.Conn, error), c ...mw.Client) *grpc.ClientConn {
	t.Helper()
	unary, stream := mw.ClientChain(c...)
	conn, err := rpc.Dial("passthrough:///orders", rpc.ClientOptions{
		UnaryInterceptors: unary, StreamInterceptors: stream,
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(dial)},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func publicStatus(err error) *status.Status { return status.Convert(rpc.Public(err)) }

func TestUpstreamKeepsOriginalStatusForResilience(t *testing.T) {
	t.Run("retry", func(t *testing.T) {
		var calls atomic.Int32
		dial := ordersBackend(t, &calls, status.Error(codes.Unavailable, "replica 10.0.0.9 offline"))
		conn := dialOrders(t, dial, mw.Retry(resil.Retry{Attempts: 3, Delay: time.Millisecond}))
		err := conn.Invoke(t.Context(), method, &mwtest.Order{}, new(mwtest.Order))
		if calls.Load() != 3 || status.Code(err) != codes.Unavailable {
			t.Fatalf("retry made %d calls and returned %v", calls.Load(), err)
		}
		if st := publicStatus(err); st.Code() != codes.Unavailable || st.Message() != "Service Unavailable" {
			t.Fatalf("public status = %v", st)
		}
	})
	t.Run("breaker", func(t *testing.T) {
		var calls atomic.Int32
		dial := ordersBackend(t, &calls, status.Error(codes.Internal, "segfault in 10.0.0.9"))
		conn := dialOrders(t, dial, mw.Breaker(resil.BreakerConfig{Failures: 1}))
		err := conn.Invoke(t.Context(), method, &mwtest.Order{}, new(mwtest.Order))
		if status.Code(err) != codes.Internal || publicStatus(err).Message() != "Internal Server Error" {
			t.Fatalf("first call = %v", err)
		}
		err = conn.Invoke(t.Context(), method, &mwtest.Order{}, new(mwtest.Order))
		if calls.Load() != 1 || !errors.Is(err, resil.ErrOpen) || status.Code(err) != codes.Unavailable {
			t.Fatalf("breaker did not open: %d calls, %v", calls.Load(), err)
		}
		if st := publicStatus(err); st.Code() != codes.Unavailable || st.Message() != "Service Unavailable" || len(st.Details()) != 0 {
			t.Fatalf("public open circuit = %v", st)
		}
	})
}

func TestUpstreamOnAnotherClient(t *testing.T) {
	var calls atomic.Int32
	fail := status.Error(codes.PermissionDenied, "role db-admin")
	filtered := rpc.Options{}.ServerOptions()
	for _, tc := range []struct {
		name string
		opts []grpc.ServerOption
		code codes.Code
	}{
		{"unmarked", nil, codes.Internal},
		{"marked", filtered, codes.PermissionDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			unary, stream := mw.ClientChain(mw.Upstream())
			conn, err := grpc.NewClient("passthrough:///orders",
				grpc.WithContextDialer(ordersBackend(t, &calls, fail, tc.opts...)),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithChainUnaryInterceptor(unary...), grpc.WithChainStreamInterceptor(stream...))
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			var trailer metadata.MD
			err = conn.Invoke(t.Context(), method, &mwtest.Order{}, new(mwtest.Order), grpc.Trailer(&trailer))
			if status.Code(err) != codes.PermissionDenied || publicStatus(err).Code() != tc.code {
				t.Fatalf("local %v, public %v", err, publicStatus(err))
			}
			if tc.opts != nil && len(trailer) == 0 {
				t.Fatal("caller trailer option did not receive the trailer")
			}
		})
	}
}

func TestBearerFailureIsNotPublicUnauthenticated(t *testing.T) {
	cause := errors.New("token endpoint 10.0.0.9 refused")
	for _, stream := range []bool{false, true} {
		m := mw.Bearer(tokenSource(func(context.Context) (string, error) { return "", cause }))
		err := clientCall(m, stream, t.Context(), method, nil, nil)
		if !errors.Is(err, cause) || status.Code(err) != codes.Unauthenticated {
			t.Fatalf("local error = %v", err)
		}
		// Upstream leaves the code chosen by Bearer.
		err = clientCall(mw.Upstream(), stream, t.Context(), method, nil, func(context.Context, ...grpc.CallOption) error { return err })
		if st := publicStatus(err); st.Code() != codes.Unavailable || st.Message() != "Service Unavailable" {
			t.Fatalf("public status = %v", st)
		}
	}
}
