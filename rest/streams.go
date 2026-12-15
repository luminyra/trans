package rest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Message is satisfied by a pointer to a generated Protobuf message type,
// such as *jobsv1.Job. The binding functions infer it from the client method.
type Message[T any] interface {
	*T
	proto.Message
}

// SSE binds a generated server-streaming RPC to a browser subscription.
// pattern is "GET" and a path template separated by a space, as in
// "GET /v1/jobs:watch". eventID, when not nil, gives each event's ID, such
// as (*jobsv1.JobEvent).GetCursor. The only option is [Resume].
func SSE[In, Out any, Request Message[In], Response Message[Out]](
	pattern string,
	open func(context.Context, Request, ...grpc.CallOption) (grpc.ServerStreamingClient[Out], error),
	eventID func(Response) string,
	opts ...HTTPOption,
) Binding {
	var id func(proto.Message) string
	if eventID != nil {
		id = func(msg proto.Message) string { return eventID(msg.(Response)) }
	}
	return sseBinding(pattern, Request(new(In)).ProtoReflect().Descriptor(), nil,
		func() proto.Message { return Request(new(In)) },
		func() proto.Message { return Response(new(Out)) },
		func(ctx context.Context, req proto.Message) (grpc.ClientStream, error) {
			return open(ctx, req.(Request))
		}, id, opts)
}

// sseBinding is [SSE] for any message type.
func sseBinding(pattern string, request protoreflect.MessageDescriptor, types typeResolver,
	newRequest, newResponse func() proto.Message, open openServerStream, eventID func(proto.Message) string, opts []HTTPOption) Binding {
	var rule bindRule
	o := applyOptions(opts)
	marshal := marshalOptions(types)
	b := newPatternBinding(pattern, http.MethodGet, sseAdapter, func(g *Gateway, w http.ResponseWriter, r *http.Request, params map[string]string) {
		g.opts.SSE.Serve(w, r, func(ctx context.Context, emit Emitter) error {
			req := newRequest()
			if err := bindRequest(req, r, params, rule); err != nil {
				return err
			}
			stream, err := open(g.outgoing(ctx, r), req)
			if err != nil {
				return rpc.Upstream(err, nil)
			}
			msg := newResponse()
			for {
				err := stream.RecvMsg(msg)
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return rpc.Upstream(err, stream.Trailer())
				}
				data, err := marshal.Marshal(msg)
				if err != nil {
					return err
				}
				var id string
				if eventID != nil {
					id = eventID(msg)
				}
				if err := emit(id, data); err != nil {
					return err
				}
			}
		}, g.WriteError)
	})
	switch {
	case b.err != nil:
	case o.body != "" || o.responseBody != "" || o.requireBody:
		b.err = errors.New("SSE bindings take only the Resume option")
	default:
		rule, b.err = compileRule(request, "", o.resume, b.pattern.Fields())
	}
	return b
}

// ProtobufSubprotocol is the WebSocket subprotocol for binary Protobuf
// messages. A client that offers it, as in new WebSocket(url, ["protobuf"]),
// exchanges each request and response as one binary message in the Protobuf
// wire format; other clients exchange ProtoJSON text messages.
const ProtobufSubprotocol = "protobuf"

// WebSocket binds a generated bidirectional RPC to a browser session.
// pattern is "GET" and a static path separated by a space, as in
// "GET /v1/chat". Each message is one request or response, as ProtoJSON text
// or, with [ProtobufSubprotocol], binary Protobuf. An empty text message
// closes the RPC send side while responses continue.
func WebSocket[In, Out any, Request Message[In], Response Message[Out]](
	pattern string,
	open func(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[In, Out], error),
) Binding {
	return webSocketBinding(pattern, nil,
		func() proto.Message { return Request(new(In)) },
		func() proto.Message { return Response(new(Out)) },
		func(ctx context.Context) (grpc.ClientStream, error) { return open(ctx) })
}

// webSocketBinding is [WebSocket] for any message type.
func webSocketBinding(pattern string, types typeResolver, newRequest, newResponse func() proto.Message, open openStream) Binding {
	b := newPatternBinding(pattern, http.MethodGet, webSocketAdapter, func(g *Gateway, w http.ResponseWriter, r *http.Request, _ map[string]string) {
		binary := offersSubprotocol(r, ProtobufSubprotocol)
		if binary {
			w.Header().Set("Sec-WebSocket-Protocol", ProtobufSubprotocol)
		}
		g.opts.WebSocket.Serve(w, r, func(ctx context.Context) (WebSocketStream, error) {
			stream, err := open(g.outgoing(ctx, r))
			if err != nil {
				return nil, socketError(err)
			}
			s := messageStream{ClientStream: stream, newRequest: newRequest, newResponse: newResponse}
			if binary {
				return protoStream{s}, nil
			}
			s.marshal, s.unmarshal = marshalOptions(types), unmarshalOptions(types)
			return jsonStream{s}, nil
		}, g.WriteError)
	})
	if b.err == nil && len(b.pattern.Fields()) > 0 {
		// The RPC opens before any request message, so nothing could hold them.
		b.err = errors.New("WebSocket paths cannot have variables")
	}
	return b
}

// offersSubprotocol reports whether the client lists name in
// Sec-WebSocket-Protocol.
func offersSubprotocol(r *http.Request, name string) bool {
	for _, value := range r.Header.Values("Sec-WebSocket-Protocol") {
		for offered := range strings.SplitSeq(value, ",") {
			if strings.TrimSpace(offered) == name {
				return true
			}
		}
	}
	return false
}

// messageStream is an RPC stream with its message types.
type messageStream struct {
	grpc.ClientStream
	newRequest, newResponse func() proto.Message
	marshal                 protojson.MarshalOptions
	unmarshal               protojson.UnmarshalOptions
}

type socketStatus struct {
	error
	code codes.Code
}

func (e socketStatus) Unwrap() error              { return e.error }
func (e socketStatus) WebSocketCloseCode() int    { return 4000 + int(e.code) }
func (e socketStatus) WebSocketServerError() bool { return trans.Code(e.code).HTTPStatus() >= 500 }
func socketError(err error) error {
	if st, ok := status.FromError(err); ok && st.Code() > codes.OK && st.Code() <= codes.Unauthenticated {
		return socketStatus{err, st.Code()}
	}
	return err
}
func (s messageStream) CloseSend() error { return socketError(s.ClientStream.CloseSend()) }

// protoStream exchanges binary Protobuf messages.
type protoStream struct{ messageStream }

// Binary makes the ws server use binary messages.
func (protoStream) Binary() bool { return true }

// Send decodes one browser message and forwards it to the RPC.
func (s protoStream) Send(data []byte) error {
	msg := s.newRequest()
	if err := proto.Unmarshal(data, msg); err != nil {
		return errInvalidMessage
	}
	return socketError(s.SendMsg(msg))
}

// Recv encodes the next RPC response as a browser message.
func (s protoStream) Recv() ([]byte, error) {
	msg := s.newResponse()
	if err := s.RecvMsg(msg); err != nil {
		return nil, socketError(err)
	}
	return proto.Marshal(msg)
}

type jsonStream struct{ messageStream }

// Send decodes one browser message and forwards it to the RPC.
func (s jsonStream) Send(data []byte) error {
	msg := s.newRequest()
	if err := s.unmarshal.Unmarshal(data, msg); err != nil {
		return errInvalidMessage
	}
	return socketError(s.SendMsg(msg))
}

// Recv encodes the next RPC response as a browser message.
func (s jsonStream) Recv() ([]byte, error) {
	msg := s.newResponse()
	if err := s.RecvMsg(msg); err != nil {
		return nil, socketError(err)
	}
	return s.marshal.Marshal(msg)
}
