package inproc

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"

	"github.com/luminyra/trans/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// streamsDesc has a client-streaming and a server-streaming method.
var streamsDesc = grpc.ServiceDesc{
	ServiceName: "test.Streams",
	HandlerType: (*any)(nil),
	Streams: []grpc.StreamDesc{
		{StreamName: "Collect", ClientStreams: true, Handler: collect},
		{StreamName: "Repeat", ServerStreams: true, Handler: repeat},
	},
}

// collect joins the messages it receives; "twice" makes it answer twice.
func collect(_ any, stream grpc.ServerStream) error {
	var parts []string
	for {
		in := new(wrapperspb.StringValue)
		err := stream.RecvMsg(in)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		parts = append(parts, in.Value)
	}
	if err := stream.SendMsg(wrapperspb.String(strings.Join(parts, "+"))); err != nil {
		return err
	}
	if len(parts) == 1 && parts[0] == "twice" {
		return stream.SendMsg(wrapperspb.String("again"))
	}
	return nil
}

// repeat sends its request back three times, or waits for cancellation
// when the request is "wait".
func repeat(_ any, stream grpc.ServerStream) error {
	in := new(wrapperspb.StringValue)
	if err := stream.RecvMsg(in); err != nil {
		return err
	}
	if method, _ := grpc.MethodFromServerStream(stream); method != "/test.Streams/Repeat" {
		return status.Errorf(codes.Internal, "method %q", method)
	}
	if in.Value == "wait" {
		<-stream.Context().Done()
		return stream.SendMsg(in)
	}
	for range 3 {
		if err := stream.SendMsg(in); err != nil {
			return err
		}
	}
	return nil
}

func TestClientStream(t *testing.T) {
	c := NewConn(rpc.Options{})
	c.RegisterService(&streamsDesc, nil)
	run := func(values ...string) (string, error) {
		s, err := c.NewStream(t.Context(), &streamsDesc.Streams[0], "/test.Streams/Collect")
		if err != nil {
			t.Fatal(err)
		}
		if s.Context() != t.Context() {
			t.Error("stream context is not the caller's")
		}
		for _, v := range values {
			if err := s.SendMsg(wrapperspb.String(v)); err != nil {
				return "", err
			}
		}
		_ = s.CloseSend()
		out := new(wrapperspb.StringValue)
		if err := s.RecvMsg(out); err != nil {
			return "", err
		}
		if err := s.RecvMsg(out); !errors.Is(err, io.EOF) {
			t.Errorf("after the response: %v", err)
		}
		return out.Value, nil
	}
	if got, err := run("a", "b"); err != nil || got != "a+b" {
		t.Fatalf("collect = %q, %v", got, err)
	}
	if _, err := run("twice"); status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "multiple responses") {
		t.Fatalf("second response: %v", err)
	}
}

func TestServerStream(t *testing.T) {
	c := NewConn(rpc.Options{})
	c.RegisterService(&streamsDesc, nil)
	open := func(ctx context.Context, value string) grpc.ClientStream {
		s, err := c.NewStream(ctx, &streamsDesc.Streams[1], "/test.Streams/Repeat")
		if err != nil {
			t.Fatal(err)
		}
		if err := s.SendMsg(wrapperspb.String(value)); err != nil {
			t.Fatal(err)
		}
		_ = s.CloseSend()
		return s
	}
	s := open(t.Context(), "x")
	var got []string
	for {
		out := new(wrapperspb.StringValue)
		if err := s.RecvMsg(out); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		got = append(got, out.Value)
	}
	if strings.Join(got, ",") != "x,x,x" {
		t.Fatalf("messages %v", got)
	}

	ctx, cancel := context.WithCancel(t.Context())
	s = open(ctx, "wait")
	cancel()
	if err := s.RecvMsg(new(wrapperspb.StringValue)); status.Code(err) != codes.Canceled {
		t.Fatalf("recv after cancel: %v", err)
	}
	if _, err := s.Header(); status.Code(err) != codes.Canceled && err != nil {
		t.Fatalf("header after cancel: %v", err)
	}
}

// recordingStats records the events of every RPC it observes.
type recordingStats struct {
	mu     sync.Mutex
	events []string
}

type statsKey struct{}

func (h *recordingStats) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	return context.WithValue(ctx, statsKey{}, info.FullMethodName)
}

func (h *recordingStats) HandleRPC(ctx context.Context, s stats.RPCStats) {
	if ctx.Value(statsKey{}) == nil {
		panic("HandleRPC without the TagRPC context")
	}
	name := strings.TrimPrefix(fmt.Sprintf("%T", s), "*stats.")
	switch s := s.(type) {
	case *stats.Begin:
		name += fmt.Sprintf("(%v,%v)", s.IsClientStream, s.IsServerStream)
	case *stats.InHeader:
		name += "(" + strings.Join(s.Header.Get("x-tenant"), ",") + ")"
	case *stats.InPayload:
		name += fmt.Sprintf("(%d)", s.Length)
	case *stats.End:
		name += "(" + status.Code(s.Error).String() + ")"
	}
	h.mu.Lock()
	h.events = append(h.events, name)
	h.mu.Unlock()
}

func (h *recordingStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (h *recordingStats) HandleConn(context.Context, stats.ConnStats) {}

func (h *recordingStats) take() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	events := strings.Join(h.events, " ")
	h.events = nil
	return events
}

func TestStatsHandlers(t *testing.T) {
	h := new(recordingStats)
	opts := rpc.Options{StatsHandlers: []stats.Handler{h}}
	var tagged bool
	opts.UnaryInterceptors = []grpc.UnaryServerInterceptor{func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		tagged = ctx.Value(statsKey{}) != nil
		return handler(ctx, req)
	}}
	conn, _ := echoConn(t, opts)
	conn.RegisterService(&streamsDesc, nil)
	ctx := metadata.AppendToOutgoingContext(t.Context(), "x-tenant", "shop")
	if err := conn.Invoke(ctx, "/test.Echo/Unary", wrapperspb.String("hi"), new(wrapperspb.StringValue)); err != nil {
		t.Fatal(err)
	}
	if got := h.take(); got != "Begin(false,false) InHeader(shop) InPayload(4) OutHeader OutPayload OutTrailer End(OK)" || !tagged {
		t.Fatalf("unary events %q, tagged %v", got, tagged)
	}
	_ = conn.Invoke(t.Context(), "/test.Echo/Unary", wrapperspb.String("fail"), new(wrapperspb.StringValue))
	if got := h.take(); got != "Begin(false,false) InHeader() InPayload(6) OutTrailer End(NotFound)" {
		t.Fatalf("failed unary events %q", got)
	}

	stream, err := conn.NewStream(t.Context(), &echoDesc.Streams[0], "/test.Echo/Bidi")
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.SendMsg(wrapperspb.String("a"))
	_ = stream.RecvMsg(new(wrapperspb.StringValue))
	_ = stream.CloseSend()
	for stream.RecvMsg(new(wrapperspb.StringValue)) == nil {
	}
	if got := h.take(); got != "Begin(true,true) InHeader() OutHeader InPayload(3) OutPayload OutPayload OutTrailer End(OK)" {
		t.Fatalf("stream events %q", got)
	}

	stream, err = conn.NewStream(t.Context(), &streamsDesc.Streams[0], "/test.Streams/Collect")
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.SendMsg(wrapperspb.String("a"))
	_ = stream.CloseSend()
	for stream.RecvMsg(new(wrapperspb.StringValue)) == nil {
	}
	if got := h.take(); got != "Begin(true,false) InHeader() InPayload(3) OutHeader OutPayload OutTrailer End(OK)" {
		t.Fatalf("client stream events %q", got)
	}
}
