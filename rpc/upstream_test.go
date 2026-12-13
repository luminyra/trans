package rpc

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
)

const relayService = "relay.v1.Relay"

// relayHandlers implements a unary, a server-streaming and a client-streaming method.
type relayHandlers struct {
	unary  func(context.Context) error
	server func(grpc.ServerStream) error
	client func(grpc.ServerStream) error
}

func registerRelay(s *grpc.Server, h relayHandlers) {
	s.RegisterService(&grpc.ServiceDesc{
		ServiceName: relayService,
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Call",
			Handler: func(impl any, ctx context.Context, decode func(any) error, intercept grpc.UnaryServerInterceptor) (any, error) {
				in := new(emptypb.Empty)
				if err := decode(in); err != nil {
					return nil, err
				}
				handler := func(ctx context.Context, _ any) (any, error) { return &emptypb.Empty{}, h.unary(ctx) }
				if intercept == nil {
					return handler(ctx, in)
				}
				return intercept(ctx, in, &grpc.UnaryServerInfo{Server: impl, FullMethod: "/" + relayService + "/Call"}, handler)
			},
		}},
		Streams: []grpc.StreamDesc{
			{StreamName: "Watch", ServerStreams: true, Handler: func(_ any, s grpc.ServerStream) error { return h.server(s) }},
			{StreamName: "Upload", ClientStreams: true, Handler: func(_ any, s grpc.ServerStream) error { return h.client(s) }},
		},
	}, struct{}{})
}

func serveRelay(t *testing.T, h relayHandlers, opts ...grpc.ServerOption) func(context.Context, string) (net.Conn, error) {
	t.Helper()
	listener := bufconn.Listen(64 << 10)
	s := grpc.NewServer(opts...)
	registerRelay(s, h)
	go func() { _ = s.Serve(listener) }()
	t.Cleanup(func() {
		s.Stop()
		_ = listener.Close()
	})
	return func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }
}

// backend returns err from every method after exchanging one message.
func backend(err *atomic.Pointer[error]) relayHandlers {
	return relayHandlers{
		unary: func(context.Context) error { return *err.Load() },
		server: func(s grpc.ServerStream) error {
			if e := s.SendMsg(&emptypb.Empty{}); e != nil {
				return e
			}
			return *err.Load()
		},
		client: func(s grpc.ServerStream) error {
			for {
				if e := s.RecvMsg(new(emptypb.Empty)); errors.Is(e, io.EOF) {
					return *err.Load()
				} else if e != nil {
					return e
				}
			}
		},
	}
}

type relayed struct {
	err     error
	trailer metadata.MD // of a unary call
}

// relay returns every error from its connection unchanged, as a handler
// that forwards a call commonly does, and reports the local status.
func relay(conn *grpc.ClientConn, local chan<- relayed) relayHandlers {
	desc := func(server bool) *grpc.StreamDesc {
		return &grpc.StreamDesc{ServerStreams: server, ClientStreams: !server}
	}
	return relayHandlers{
		unary: func(ctx context.Context) error {
			var trailer metadata.MD
			err := conn.Invoke(ctx, "/"+relayService+"/Call", &emptypb.Empty{}, new(emptypb.Empty), grpc.Trailer(&trailer))
			local <- relayed{err, trailer}
			return err
		},
		server: func(s grpc.ServerStream) error {
			stream, err := conn.NewStream(s.Context(), desc(true), "/"+relayService+"/Watch")
			if err == nil {
				if err = stream.SendMsg(&emptypb.Empty{}); err == nil {
					err = stream.CloseSend()
				}
			}
			for err == nil {
				err = stream.RecvMsg(new(emptypb.Empty))
			}
			local <- relayed{err: err}
			return err
		},
		client: func(s grpc.ServerStream) error {
			stream, err := conn.NewStream(s.Context(), desc(false), "/"+relayService+"/Upload")
			if err == nil {
				if err = stream.SendMsg(&emptypb.Empty{}); err == nil {
					if err = stream.CloseSend(); err == nil {
						err = stream.RecvMsg(new(emptypb.Empty))
					}
				}
			}
			local <- relayed{err: err}
			return err
		},
	}
}

func externalCall(t *testing.T, conn *grpc.ClientConn, method string) error {
	t.Helper()
	ctx := t.Context()
	switch method {
	case "Call":
		return conn.Invoke(ctx, "/"+relayService+"/Call", &emptypb.Empty{}, new(emptypb.Empty))
	case "Watch":
		stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true}, "/"+relayService+"/Watch")
		if err != nil {
			return err
		}
		if err := stream.SendMsg(&emptypb.Empty{}); err != nil {
			return err
		}
		_ = stream.CloseSend()
		for {
			if err := stream.RecvMsg(new(emptypb.Empty)); err != nil {
				return err
			}
		}
	default:
		stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true}, "/"+relayService+"/Upload")
		if err != nil {
			return err
		}
		_ = stream.SendMsg(&emptypb.Empty{})
		_ = stream.CloseSend()
		return stream.RecvMsg(new(emptypb.Empty))
	}
}

func plainClient(t *testing.T, dial func(context.Context, string) (net.Conn, error)) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient("passthrough:///relay", grpc.WithContextDialer(dial), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestDownstreamStatusThroughHandler(t *testing.T) {
	var fail atomic.Pointer[error]
	foreign := serveRelay(t, backend(&fail))
	luminyra := serveRelay(t, backend(&fail), Options{}.ServerOptions()...)
	refused := func(context.Context, string) (net.Conn, error) {
		return nil, errors.New("dial tcp 10.0.0.9:443: connect: connection refused")
	}
	detailed, _ := status.New(codes.Unauthenticated, "token for 10.0.0.9 expired").
		WithDetails(&errdetails.ErrorInfo{Domain: "backend.internal", Reason: "TOKEN_EXPIRED"})
	for _, tc := range []struct {
		name    string
		dial    func(context.Context, string) (net.Conn, error)
		trust   bool
		err     error
		code    codes.Code // seen by the external caller
		message string
		details int
	}{
		{"unreachable", refused, false, nil, codes.Unavailable, "Service Unavailable", 0},
		{"unauthenticated", foreign, false, detailed.Err(), codes.Internal, "Internal Server Error", 0},
		{"permission denied", foreign, false, status.Error(codes.PermissionDenied, "role db-admin"), codes.Internal, "Internal Server Error", 0},
		{"invalid argument", foreign, false, status.Error(codes.InvalidArgument, "field shard"), codes.Internal, "Internal Server Error", 0},
		{"resource exhausted", foreign, false, status.Error(codes.ResourceExhausted, "pool db-1"), codes.Unavailable, "Service Unavailable", 0},
		{"deadline", foreign, false, status.Error(codes.DeadlineExceeded, "query on db-1"), codes.DeadlineExceeded, "Gateway Timeout", 0},
		{"public not found", luminyra, false, status.Error(codes.NotFound, "no such order"), codes.NotFound, "no such order", 0},
		{"public unauthenticated", luminyra, false, detailed.Err(), codes.Unauthenticated, "token for 10.0.0.9 expired", 1},
		{"trusted", foreign, true, detailed.Err(), codes.Unauthenticated, "token for 10.0.0.9 expired", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fail.Store(&tc.err)
			down, err := Dial("passthrough:///backend", ClientOptions{
				TrustStatus: tc.trust,
				DialOptions: []grpc.DialOption{grpc.WithContextDialer(tc.dial)},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer down.Close()
			local := make(chan relayed, 1)
			external := plainClient(t, serveRelay(t, relay(down, local), Options{}.ServerOptions()...))
			want := status.Convert(tc.err)
			if tc.err == nil {
				want = status.New(codes.Unavailable, "10.0.0.9")
			}
			public := !tc.trust && tc.err != nil && tc.message == want.Message()
			for _, method := range []string{"Call", "Watch", "Upload"} {
				st := status.Convert(externalCall(t, external, method))
				if st.Code() != tc.code || st.Message() != tc.message || len(st.Details()) != tc.details {
					t.Errorf("%s: external caller sees %v with %d details", method, st, len(st.Details()))
				}
				if !tc.trust && tc.details == 0 && strings.Contains(st.Message(), "10.0.0.9") {
					t.Errorf("%s: internal address leaked", method)
				}
				got := <-local
				if status.Code(got.err) != want.Code() || !strings.Contains(status.Convert(got.err).Message(), want.Message()) {
					t.Errorf("%s: handler sees %v, want the original %v", method, got.err, want)
				}
				// The handler's own trailer option still receives the trailer.
				if method == "Call" && (len(got.trailer.Get(publicStatusKey)) > 0) != public {
					t.Errorf("%s: handler trailer = %v", method, got.trailer)
				}
			}
		})
	}
}
