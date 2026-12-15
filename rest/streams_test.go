package rest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/trans/sse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func gatewayWithBindings(t *testing.T, opts Options, bindings ...Binding) *Gateway {
	t.Helper()
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	opts.Conn = new(grpc.ClientConn)
	gw := New(server, opts)
	err := gw.Register(Service{
		Name:     "test.Bindings",
		Install:  func(grpc.ServiceRegistrar) {},
		Bindings: bindings,
	})
	if err != nil {
		t.Fatal(err)
	}
	return gw
}

type eventRecorder struct {
	*httptest.ResponseRecorder
	deadlineErr error
}

func (w eventRecorder) SetWriteDeadline(time.Time) error { return w.deadlineErr }

type receiveStream struct {
	grpc.ClientStream
	recv    func() (*wrapperspb.StringValue, error)
	trailer metadata.MD
}

// RecvMsg copies the next message, as a generated client's Recv would.
func (s receiveStream) RecvMsg(m any) error {
	msg, err := s.recv()
	if err == nil {
		proto.Reset(m.(proto.Message))
		proto.Merge(m.(proto.Message), msg)
	}
	return err
}
func (s receiveStream) Recv() (*wrapperspb.StringValue, error) {
	m := new(wrapperspb.StringValue)
	return m, s.RecvMsg(m)
}
func (s receiveStream) Trailer() metadata.MD { return s.trailer }

// publicStatus marks err as filtered by a trans Endpoint, as a real backend would.
const publicStatusKey = "trans-public-status"

func publicStatus(opts []grpc.CallOption, err error) error {
	for _, o := range opts {
		if t, ok := o.(grpc.TrailerCallOption); ok {
			*t.TrailerAddr = metadata.Pairs(publicStatusKey, "1")
		}
	}
	return err
}

func TestSSE(t *testing.T) {
	failure := errors.New("stream failed")
	for _, tt := range []struct {
		name, query, data         string
		openErr, recvErr, emitErr error
		trailer                   metadata.MD
		wantCode                  int
		wantFrame                 string
	}{
		{name: "event and EOF", data: "value", wantCode: 200, wantFrame: "id: value\ndata: \"value\"\n\n"},
		{name: "no event ID", data: "value", wantCode: 200, wantFrame: "data: \"value\"\n\n"},
		{name: "request binding", query: "?value=conflicting-cursor", wantCode: 400},
		{name: "open", openErr: failure, wantCode: 500},
		{name: "receive", recvErr: failure, wantCode: 500},
		{name: "backend status", recvErr: status.Error(codes.NotFound, "no such job"), trailer: metadata.Pairs(publicStatusKey, "1"), wantCode: 404, wantFrame: "no such job"},
		{name: "client status", recvErr: status.Error(codes.Unavailable, "dial tcp 10.0.0.7:9090"), wantCode: 503, wantFrame: "Service Unavailable"},
		{name: "encode", data: "\xff", wantCode: 500},
		{name: "emit", data: "value", emitErr: failure, wantCode: 500},
	} {
		t.Run(tt.name, func(t *testing.T) {
			open := func(_ context.Context, req *wrapperspb.StringValue, _ ...grpc.CallOption) (grpc.ServerStreamingClient[wrapperspb.StringValue], error) {
				if req.Value != "cursor" {
					t.Fatalf("resume cursor = %q", req.Value)
				}
				received := false
				return receiveStream{recv: func() (*wrapperspb.StringValue, error) {
					if received {
						return nil, io.EOF
					}
					received = true
					return wrapperspb.String(tt.data), tt.recvErr
				}, trailer: tt.trailer}, tt.openErr
			}
			opts := Options{SSE: &sse.Server{InitialResponseDelay: -1, HeartbeatInterval: -1}}
			var binding Binding
			if tt.name == "no event ID" {
				binding = SSE("GET /events", open, nil, Resume("value"))
			} else {
				binding = SSE("GET /events", open, (*wrapperspb.StringValue).GetValue, Resume("value"))
			}
			gw := gatewayWithBindings(t, opts, binding)
			r := httptest.NewRequest(http.MethodGet, "/events"+tt.query, nil)
			r.Header.Set("Last-Event-ID", "cursor")
			w := eventRecorder{ResponseRecorder: httptest.NewRecorder(), deadlineErr: tt.emitErr}
			gw.ServeHTTP(w, r)
			if w.Code != tt.wantCode || (tt.wantFrame != "" && !strings.Contains(w.Body.String(), tt.wantFrame)) {
				t.Fatalf("response = %d %q", w.Code, w.Body.String())
			}
		})
	}
}

type socketHandler func(http.ResponseWriter, *http.Request, func(context.Context) (WebSocketStream, error))

func (h socketHandler) Serve(w http.ResponseWriter, r *http.Request, open func(context.Context) (WebSocketStream, error), _ func(http.ResponseWriter, *http.Request, error)) {
	h(w, r, open)
}

type duplexStream struct {
	receiveStream
	send      func(*wrapperspb.StringValue) error
	closeSend func() error
}

func (s duplexStream) SendMsg(msg any) error                  { return s.send(msg.(*wrapperspb.StringValue)) }
func (s duplexStream) Send(msg *wrapperspb.StringValue) error { return s.SendMsg(msg) }
func (s duplexStream) CloseSend() error                       { return s.closeSend() }

func TestWebSocket(t *testing.T) {
	for _, openErr := range []error{nil, errors.New("stream open failed")} {
		received := false
		handler := socketHandler(func(_ http.ResponseWriter, r *http.Request, open func(context.Context) (WebSocketStream, error)) {
			stream, err := open(r.Context())
			if err != openErr {
				t.Fatalf("open error = %v, want %v", err, openErr)
			}
			if err != nil {
				return
			}
			if err := stream.Send([]byte(`"hello"`)); err != nil {
				t.Fatal(err)
			}
			if err := stream.Send([]byte(`{`)); err == nil {
				t.Fatal("accepted invalid ProtoJSON")
			}
			if data, err := stream.Recv(); err != nil || string(data) != `"reply"` {
				t.Fatalf("received %s, %v", data, err)
			}
			if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
				t.Fatalf("missing stream close: %v", err)
			}
		})
		open := func(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[wrapperspb.StringValue, wrapperspb.StringValue], error) {
			return duplexStream{
				send: func(msg *wrapperspb.StringValue) error {
					if msg.Value != "hello" {
						t.Fatalf("sent %q", msg.Value)
					}
					return nil
				},
				recv: func() (*wrapperspb.StringValue, error) {
					if received {
						return nil, io.EOF
					}
					received = true
					return wrapperspb.String("reply"), nil
				},
			}, openErr
		}
		gw := gatewayWithBindings(t, Options{WebSocket: handler}, WebSocket("GET /socket", open))
		gw.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/socket", nil))
	}
}

func TestWebSocketHalfClose(t *testing.T) {
	closed, received := false, false
	handler := socketHandler(func(_ http.ResponseWriter, r *http.Request, open func(context.Context) (WebSocketStream, error)) {
		stream, err := open(r.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.CloseSend(); err != nil || !closed {
			t.Fatalf("CloseSend called = %t, error = %v", closed, err)
		}
		if data, err := stream.Recv(); err != nil || string(data) != `"reply"` {
			t.Fatalf("received %s, %v", data, err)
		}
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("missing stream close: %v", err)
		}
	})
	open := func(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[wrapperspb.StringValue, wrapperspb.StringValue], error) {
		return duplexStream{
			send: func(*wrapperspb.StringValue) error {
				t.Fatal("half-close forwarded as a gRPC message")
				return nil
			},
			closeSend: func() error {
				closed = true
				return nil
			},
			recv: func() (*wrapperspb.StringValue, error) {
				if received {
					return nil, io.EOF
				}
				received = true
				return wrapperspb.String("reply"), nil
			},
		}, nil
	}
	gw := gatewayWithBindings(t, Options{WebSocket: handler}, WebSocket("GET /socket", open))
	gw.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/socket", nil))
	if !closed || !received {
		t.Fatal("half-close did not complete")
	}
}

func TestWebSocketProtobuf(t *testing.T) {
	received := false
	handler := socketHandler(func(w http.ResponseWriter, r *http.Request, open func(context.Context) (WebSocketStream, error)) {
		if got := w.Header().Get("Sec-WebSocket-Protocol"); got != ProtobufSubprotocol {
			t.Fatalf("subprotocol = %q", got)
		}
		stream, err := open(r.Context())
		if err != nil {
			t.Fatal(err)
		}
		if b, ok := stream.(interface{ Binary() bool }); !ok || !b.Binary() {
			t.Fatal("stream is not binary")
		}
		hello, _ := proto.Marshal(wrapperspb.String("hello"))
		if err := stream.Send(hello); err != nil {
			t.Fatal(err)
		}
		if err := stream.Send([]byte{0xff}); !errors.Is(err, errInvalidMessage) {
			t.Fatalf("invalid Protobuf: %v", err)
		}
		data, err := stream.Recv()
		reply := new(wrapperspb.StringValue)
		if err != nil || proto.Unmarshal(data, reply) != nil || reply.Value != "reply" {
			t.Fatalf("received %x, %v", data, err)
		}
		if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
			t.Fatalf("missing stream close: %v", err)
		}
	})
	open := func(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[wrapperspb.StringValue, wrapperspb.StringValue], error) {
		return duplexStream{
			send: func(msg *wrapperspb.StringValue) error {
				if msg.Value != "hello" {
					t.Fatalf("sent %q", msg.Value)
				}
				return nil
			},
			recv: func() (*wrapperspb.StringValue, error) {
				if received {
					return nil, io.EOF
				}
				received = true
				return wrapperspb.String("reply"), nil
			},
		}, nil
	}
	gw := gatewayWithBindings(t, Options{WebSocket: handler}, WebSocket("GET /socket", open))
	r := httptest.NewRequest(http.MethodGet, "/socket", nil)
	r.Header.Add("Sec-WebSocket-Protocol", "json")
	r.Header.Add("Sec-WebSocket-Protocol", "mqtt, protobuf")
	gw.ServeHTTP(httptest.NewRecorder(), r)
	if !received {
		t.Fatal("stream did not run")
	}
}

func TestOffersSubprotocol(t *testing.T) {
	for _, tc := range []struct {
		offers []string
		want   bool
	}{
		{nil, false},
		{[]string{"protobuf"}, true},
		{[]string{"json , protobuf "}, true},
		{[]string{"json", "protobuf"}, true},
		{[]string{"protobufs", "x-protobuf"}, false},
	} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		for _, o := range tc.offers {
			r.Header.Add("Sec-WebSocket-Protocol", o)
		}
		if got := offersSubprotocol(r, ProtobufSubprotocol); got != tc.want {
			t.Errorf("%q: %t", tc.offers, got)
		}
	}
}

func TestRPCSocketStatus(t *testing.T) {
	for _, code := range []codes.Code{codes.InvalidArgument, codes.PermissionDenied, codes.Unavailable} {
		stream := jsonStream{messageStream{ClientStream: duplexStream{recv: func() (*wrapperspb.StringValue, error) { return nil, status.Error(code, "private") }}, newResponse: func() proto.Message { return new(wrapperspb.StringValue) }}}
		_, err := stream.Recv()
		coded, ok := err.(interface {
			WebSocketCloseCode() int
			WebSocketServerError() bool
		})
		if !ok || coded.WebSocketCloseCode() != 4000+int(code) || coded.WebSocketServerError() != (code == codes.Unavailable) {
			t.Errorf("code %v: %v", code, err)
		}
	}
}
