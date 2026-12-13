package rest

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/sse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// echo is a hand-written service in the shape protoc-gen-go-grpc generates.
type echo struct {
	t        *testing.T
	canceled chan struct{}
}

var echoDesc = grpc.ServiceDesc{
	ServiceName: "test.Echo",
	HandlerType: (*any)(nil),
	Methods:     []grpc.MethodDesc{{MethodName: "Unary", Handler: echoUnaryHandler}},
	Streams:     []grpc.StreamDesc{{StreamName: "Bidi", Handler: echoBidiHandler, ServerStreams: true, ClientStreams: true}},
}

func echoUnaryHandler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(wrapperspb.StringValue)
	if err := dec(in); err != nil {
		return nil, err
	}
	handler := func(ctx context.Context, req any) (any, error) {
		return srv.(*echo).unary(ctx, req.(*wrapperspb.StringValue))
	}
	return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: "/test.Echo/Unary"}, handler)
}

func echoBidiHandler(srv any, stream grpc.ServerStream) error { return srv.(*echo).bidi(stream) }

func (e *echo) unary(ctx context.Context, in *wrapperspb.StringValue) (*wrapperspb.StringValue, error) {
	switch in.Value {
	case "fail":
		return nil, status.Error(codes.NotFound, "no such echo")
	case "private":
		return nil, errors.New("db password=hunter2")
	case "nil":
		return nil, nil
	case "panic":
		panic("handler bug")
	case "response headers":
		_ = grpc.SetHeader(ctx, metadata.Pairs("location", "/echo/1", "etag", `"v1"`, "x-private", "secret", "set-cookie", "a=1", "set-cookie", "b=2"))
		_ = grpc.SetHeader(ctx, metadata.Pairs("etag", "bad\nvalue"))
		return in, nil
	case "failing headers":
		_ = grpc.SetHeader(ctx, metadata.Pairs("etag", `"v1"`))
		_ = grpc.SetTrailer(ctx, metadata.Pairs("retry-after", "5", "x-private", "secret"))
		return nil, status.Error(codes.Unavailable, "busy")
	case "ignore deadline":
		time.Sleep(50 * time.Millisecond)
		return in, nil
	case "block":
		<-ctx.Done()
		return nil, ctx.Err()
	case "headers":
		md, _ := metadata.FromIncomingContext(ctx)
		return wrapperspb.String(strings.Join(md.Get("x-tenant"), ",") + "|" + strings.Join(md.Get("authorization"), ",")), nil
	case "context":
		md, _ := metadata.FromIncomingContext(ctx)
		if out, _ := metadata.FromOutgoingContext(ctx); len(out) != 0 {
			e.t.Errorf("handler inherited outgoing metadata %v", out)
		}
		p, _ := peer.FromContext(ctx)
		_, hasDeadline := ctx.Deadline()
		_ = grpc.SetHeader(ctx, metadata.Pairs("h", "1"))
		if method, _ := grpc.Method(ctx); method != "/test.Echo/Unary" {
			e.t.Errorf("method %q", method)
		}
		if err := grpc.SendHeader(ctx, nil); err != nil || grpc.SetHeader(ctx, metadata.Pairs("late", "1")) == nil {
			e.t.Errorf("header accepted after SendHeader: %v", err)
		}
		_ = grpc.SetTrailer(ctx, metadata.Pairs("t", "2"))
		in.Value = "mutated by server" // The caller's request must not change.
		return wrapperspb.String(strings.Join(md.Get("x-tenant"), ",") + "|" + p.Addr.String() + "|" + map[bool]string{true: "deadline"}[hasDeadline]), nil
	}
	return wrapperspb.String(in.Value), nil
}

func (e *echo) bidi(stream grpc.ServerStream) error {
	_ = stream.SetHeader(metadata.Pairs("h", "stream"))
	if method, _ := grpc.Method(stream.Context()); method != "/test.Echo/Bidi" {
		e.t.Errorf("method %q", method)
	}
	if err := stream.SendHeader(nil); err != nil || stream.SetHeader(metadata.Pairs("late", "1")) == nil {
		e.t.Errorf("header accepted after SendHeader: %v", err)
	}
	for {
		in := wrapperspb.String("stale") // RecvMsg replaces the whole message.
		err := stream.RecvMsg(in)
		if errors.Is(err, io.EOF) {
			stream.SetTrailer(metadata.Pairs("t", "stream"))
			return stream.SendMsg(wrapperspb.String("done"))
		}
		if err != nil {
			if e.canceled != nil && status.Code(err) == codes.Canceled {
				close(e.canceled)
			}
			return err
		}
		switch in.Value {
		case "panic":
			panic("stream bug")
		case "fail":
			return status.Error(codes.FailedPrecondition, "stream refused")
		case "wait":
			<-stream.Context().Done()
			close(e.canceled)
			return stream.Context().Err()
		}
		reply := wrapperspb.String("echo:" + in.Value)
		if err := stream.SendMsg(reply); err != nil {
			return err
		}
		reply.Value = "mutated after send" // The client already has its own copy.
	}
}

func localEcho(t *testing.T, opts Options) (*Gateway, *echo) {
	t.Helper()
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	g := New(server, opts)
	impl := &echo{t: t, canceled: make(chan struct{})}
	if err := g.Register(Service{Name: "test.Echo", Install: func(s grpc.ServiceRegistrar) { s.RegisterService(&echoDesc, impl) }}); err != nil {
		t.Fatal(err)
	}
	if _, ok := server.GetServiceInfo()["test.Echo"]; !ok {
		t.Fatal("in-process registration skipped the native server")
	}
	return g, impl
}

func TestLocalUnary(t *testing.T) {
	var order []string
	trace := func(name string) grpc.UnaryServerInterceptor {
		return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			order = append(order, name+":"+info.FullMethod)
			return handler(ctx, req)
		}
	}
	g, _ := localEcho(t, Options{RPC: rpc.Options{UnaryInterceptors: []grpc.UnaryServerInterceptor{trace("a"), trace("b")}}})
	conn := g.Conn()
	ctx, cancel := context.WithTimeout(metadata.AppendToOutgoingContext(t.Context(), "x-tenant", "shop"), time.Minute)
	defer cancel()

	in, out := wrapperspb.String("context"), new(wrapperspb.StringValue)
	var header, trailer metadata.MD
	var p peer.Peer
	if err := conn.Invoke(ctx, "/test.Echo/Unary", in, out, grpc.Header(&header), grpc.Trailer(&trailer), grpc.Peer(&p)); err != nil {
		t.Fatal(err)
	}
	if out.Value != "shop|inprocess|deadline" || in.Value != "context" || header.Get("h")[0] != "1" || trailer.Get("t")[0] != "2" || p.Addr.Network() != "inprocess" {
		t.Fatalf("reply %q, request %q, header %v, trailer %v, peer %v", out.Value, in.Value, header, trailer, p.Addr)
	}
	if strings.Join(order, " ") != "a:/test.Echo/Unary b:/test.Echo/Unary" {
		t.Fatalf("interceptor order %v", order)
	}

	// A call the gateway makes for an HTTP request has the client as its
	// peer; the handler's own in-process calls do not.
	r := httptest.NewRequest("GET", "/", nil)
	r.RemoteAddr = "192.0.2.1:4242"
	viaGateway := serverContext(withClientAddr(t.Context(), r), &localTransport{})
	if p, _ := peer.FromContext(viaGateway); p.Addr.String() != "192.0.2.1:4242" || p.Addr.Network() != "tcp" {
		t.Fatalf("gateway call peer %v", p.Addr)
	}
	if p, _ := peer.FromContext(serverContext(viaGateway, &localTransport{})); p.Addr.Network() != "inprocess" {
		t.Fatalf("nested call peer %v", p.Addr)
	}
	r.RemoteAddr = "pipe"
	if p, _ := peer.FromContext(serverContext(withClientAddr(t.Context(), r), &localTransport{})); p.Addr.Network() != "inprocess" {
		t.Fatalf("peer for an unparseable RemoteAddr: %v", p.Addr)
	}

	for _, tc := range []struct {
		method, value string
		code          codes.Code
		message       string
		public        bool
	}{
		{"/test.Echo/Unary", "fail", codes.NotFound, "no such echo", true},
		{"/test.Echo/Unary", "private", codes.Internal, "Internal Server Error", true},
		{"/test.Echo/Unary", "nil", codes.Internal, "grpc: handler returned a nil response", false},
		{"/test.Echo/Missing", "", codes.Unimplemented, "unknown method /test.Echo/Missing", false},
		{"/test.Echo/Bidi", "", codes.Unimplemented, "unknown method /test.Echo/Bidi", false},
	} {
		var trailer metadata.MD
		err := conn.Invoke(t.Context(), tc.method, wrapperspb.String(tc.value), new(wrapperspb.StringValue), grpc.Trailer(&trailer))
		st := status.Convert(err)
		if st.Code() != tc.code || st.Message() != tc.message || (len(trailer.Get(publicStatusKey)) > 0) != tc.public {
			t.Errorf("%s %q: %v, trailer %v", tc.method, tc.value, err, trailer)
		}
	}
}

func TestLocalUnaryDeadlineReturnsBeforeHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		finished := make(chan struct{})
		slow := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
			defer close(finished)
			time.Sleep(time.Second)
			_ = grpc.SetHeader(ctx, metadata.Pairs("late", "header"))
			_ = grpc.SetTrailer(ctx, metadata.Pairs("late", "trailer"))
			return req, nil
		}
		g, _ := localEcho(t, Options{RPC: rpc.Options{UnaryInterceptors: []grpc.UnaryServerInterceptor{slow}}})
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
		defer cancel()
		in, out := wrapperspb.String("request"), wrapperspb.String("unchanged")
		var header, trailer metadata.MD
		err := g.Conn().Invoke(ctx, "/test.Echo/Unary", in, out, grpc.Header(&header), grpc.Trailer(&trailer))
		if status.Code(err) != codes.DeadlineExceeded || time.Since(start) != time.Millisecond {
			t.Fatalf("Invoke returned %v after %s", err, time.Since(start))
		}
		in.Value = "reused"
		<-finished
		synctest.Wait()
		if out.Value != "unchanged" || len(header) != 0 || len(trailer) != 0 {
			t.Fatalf("late response %v, header %v, trailer %v", out, header, trailer)
		}
	})
}

func TestLocalUnaryCanceledBeforeDecode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		decoded := make(chan string, 1)
		delayed := func(_ any, _ context.Context, decode func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
			cancel()
			time.Sleep(time.Second)
			in := new(wrapperspb.StringValue)
			if err := decode(in); err != nil {
				return nil, err
			}
			decoded <- in.Value
			return in, nil
		}
		c := newLocalConn(rpc.Options{})
		c.add(&grpc.ServiceDesc{
			ServiceName: "test.Delayed",
			Methods:     []grpc.MethodDesc{{MethodName: "Read", Handler: delayed}},
		}, nil)
		in := wrapperspb.String("original")
		start := time.Now()
		err := c.Invoke(ctx, "/test.Delayed/Read", in, new(wrapperspb.StringValue))
		if status.Code(err) != codes.Canceled || time.Since(start) != 0 {
			t.Fatalf("Invoke returned %v after %s", err, time.Since(start))
		}
		in.Value = "reused"
		if got := <-decoded; got != "original" {
			t.Fatalf("server decoded %q after the caller reused its request", got)
		}
		if err := c.Invoke(ctx, "/test.Delayed/Read", in, new(wrapperspb.StringValue)); status.Code(err) != codes.Canceled {
			t.Fatalf("already canceled call returned %v", err)
		}
	})
}

func TestLocalStream(t *testing.T) {
	g, impl := localEcho(t, Options{RPC: rpc.Options{StreamInterceptors: []grpc.StreamServerInterceptor{
		func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if !info.IsClientStream || !info.IsServerStream || info.FullMethod != "/test.Echo/Bidi" {
				t.Errorf("stream info %+v", info)
			}
			return handler(srv, ss)
		},
	}}})
	open := func(ctx context.Context, opts ...grpc.CallOption) *grpc.GenericClientStream[wrapperspb.StringValue, wrapperspb.StringValue] {
		stream, err := g.Conn().NewStream(ctx, &echoDesc.Streams[0], "/test.Echo/Bidi", opts...)
		if err != nil {
			t.Fatal(err)
		}
		return &grpc.GenericClientStream[wrapperspb.StringValue, wrapperspb.StringValue]{ClientStream: stream}
	}

	t.Run("messages, half-close and metadata", func(t *testing.T) {
		var trailerOpt metadata.MD
		s := open(t.Context(), grpc.Trailer(&trailerOpt))
		if s.Trailer() != nil {
			t.Fatal("trailer before the stream ended")
		}
		if header, err := s.Header(); err != nil || header.Get("h")[0] != "stream" {
			t.Fatalf("header %v, %v", header, err)
		}
		msg := wrapperspb.String("a")
		if err := s.Send(msg); err != nil {
			t.Fatal(err)
		}
		msg.Value = "changed after send" // The server already has its own copy.
		if got, err := s.Recv(); err != nil || got.Value != "echo:a" {
			t.Fatalf("recv %v, %v", got, err)
		}
		if err := s.CloseSend(); err != nil {
			t.Fatal(err)
		}
		if got, err := s.Recv(); err != nil || got.Value != "done" {
			t.Fatalf("final message %v, %v", got, err)
		}
		if _, err := s.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("end of stream: %v", err)
		}
		if s.Trailer().Get("t")[0] != "stream" || trailerOpt.Get("t")[0] != "stream" {
			t.Fatalf("trailer %v, option %v", s.Trailer(), trailerOpt)
		}
		if err := s.SendMsg(wrapperspb.String("late")); err == nil {
			t.Fatal("send after CloseSend succeeded")
		}
	})

	t.Run("server error", func(t *testing.T) {
		s := open(t.Context())
		if err := s.Send(wrapperspb.String("fail")); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Recv(); status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "stream refused" {
			t.Fatalf("recv %v", err)
		}
		if err := s.Send(wrapperspb.String("x")); !errors.Is(err, io.EOF) {
			t.Fatalf("send after the server finished: %v", err)
		}
		if len(s.Trailer().Get(publicStatusKey)) == 0 {
			t.Fatalf("filtered stream status was not marked: %v", s.Trailer())
		}
	})

	t.Run("cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		s := open(ctx)
		if err := s.Send(wrapperspb.String("wait")); err != nil {
			t.Fatal(err)
		}
		cancel()
		select {
		case <-impl.canceled:
		case <-time.After(5 * time.Second):
			t.Fatal("handler context was not canceled")
		}
		if _, err := s.Recv(); status.Code(err) != codes.Canceled {
			t.Fatalf("recv after cancel: %v", err)
		}
		if err := s.Send(wrapperspb.String("x")); err == nil {
			t.Fatal("send after cancel succeeded")
		}
		if _, err := s.Header(); status.Code(err) != codes.Canceled && err != nil {
			t.Fatalf("header after cancel: %v", err)
		}
	})

	if _, err := g.Conn().NewStream(t.Context(), &grpc.StreamDesc{}, "/test.Echo/Unary"); status.Code(err) != codes.Unimplemented {
		t.Fatalf("unary method as stream: %v", err)
	}
}

// Generated clients and the health service work unchanged in-process, through
// both a unary binding and an SSE subscription.
func TestLocalGateway(t *testing.T) {
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	hs := health.NewServer()
	hs.SetServingStatus("jobs", healthpb.HealthCheckResponse_SERVING)
	gw := New(server, Options{SSE: &sse.Server{InitialResponseDelay: -1, HeartbeatInterval: -1}})
	client := healthpb.NewHealthClient(gw.Conn())
	err := gw.Register(Service{
		Name:    "grpc.health.v1.Health",
		Install: func(s grpc.ServiceRegistrar) { healthpb.RegisterHealthServer(s, hs) },
		Bindings: []Binding{
			Unary("GET /health/{service}", client.Check),
			SSE("GET /health/{service}/watch", client.Watch, nil),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]string{
		"/health/jobs":    `{"status":"SERVING"}`,
		"/health/missing": `"detail":"unknown service"`,
	} {
		w := httptest.NewRecorder()
		gw.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if !strings.Contains(w.Body.String(), want) {
			t.Errorf("GET %s = %d %s, want %s", path, w.Code, w.Body, want)
		}
	}

	srv := httptest.NewServer(gw)
	defer srv.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", srv.URL+"/health/jobs/watch", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || line != "data: {\"status\":\"SERVING\"}\n" {
		t.Fatalf("first event %q, %v", line, err)
	}
}
