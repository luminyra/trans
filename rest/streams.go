package rest

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/luminyra/trans/rpc"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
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
	var rule bindRule
	o := applyOptions(opts)
	b := newPatternBinding(pattern, http.MethodGet, sseAdapter, func(g *Gateway, w http.ResponseWriter, r *http.Request, params map[string]string) {
		g.opts.SSE.Serve(w, r, func(ctx context.Context, emit Emitter) error {
			req := Request(new(In))
			if err := bindRequest(req, r, params, rule); err != nil {
				return err
			}
			stream, err := open(g.outgoing(ctx, r), req)
			if err != nil {
				return rpc.Upstream(err, nil)
			}
			for {
				msg, err := stream.Recv()
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return rpc.Upstream(err, stream.Trailer())
				}
				data, err := responseOptions.Marshal(Response(msg))
				if err != nil {
					return err
				}
				var id string
				if eventID != nil {
					id = eventID(Response(msg))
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
		rule, b.err = compileRule(Request(new(In)).ProtoReflect().Descriptor(), "", o.resume, b.pattern.Fields())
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
	b := newPatternBinding(pattern, http.MethodGet, webSocketAdapter, func(g *Gateway, w http.ResponseWriter, r *http.Request, _ map[string]string) {
		binary := offersSubprotocol(r, ProtobufSubprotocol)
		if binary {
			w.Header().Set("Sec-WebSocket-Protocol", ProtobufSubprotocol)
		}
		g.opts.WebSocket.Serve(w, r, func(ctx context.Context) (WebSocketStream, error) {
			stream, err := open(g.outgoing(ctx, r))
			if err != nil {
				return nil, err
			}
			if binary {
				return protoStream[In, Out, Request, Response]{stream}, nil
			}
			return jsonStream[In, Out, Request, Response]{stream}, nil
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

// protoStream exchanges binary Protobuf messages.
type protoStream[In, Out any, Request Message[In], Response Message[Out]] struct {
	grpc.BidiStreamingClient[In, Out]
}

// Binary makes the ws server use binary messages.
func (protoStream[In, Out, Request, Response]) Binary() bool { return true }

// Send decodes one browser message and forwards it to the RPC.
func (s protoStream[In, Out, Request, Response]) Send(data []byte) error {
	msg := Request(new(In))
	if err := proto.Unmarshal(data, msg); err != nil {
		return errInvalidMessage
	}
	return s.BidiStreamingClient.Send(msg)
}

// Recv encodes the next RPC response as a browser message.
func (s protoStream[In, Out, Request, Response]) Recv() ([]byte, error) {
	msg, err := s.BidiStreamingClient.Recv()
	if err != nil {
		return nil, err
	}
	return proto.Marshal(Response(msg))
}

type jsonStream[In, Out any, Request Message[In], Response Message[Out]] struct {
	grpc.BidiStreamingClient[In, Out]
}

// Send decodes one browser message and forwards it to the RPC.
func (s jsonStream[In, Out, Request, Response]) Send(data []byte) error {
	msg := Request(new(In))
	if err := requestOptions.Unmarshal(data, msg); err != nil {
		return errInvalidMessage
	}
	return s.BidiStreamingClient.Send(msg)
}

// Recv encodes the next RPC response as a browser message.
func (s jsonStream[In, Out, Request, Response]) Recv() ([]byte, error) {
	msg, err := s.BidiStreamingClient.Recv()
	if err != nil {
		return nil, err
	}
	return responseOptions.Marshal(Response(msg))
}
