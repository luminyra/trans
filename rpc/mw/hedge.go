package mw

import (
	"context"
	"reflect"
	"slices"

	"github.com/luminyra/resil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

// Hedge issues backup unary calls for NO_SIDE_EFFECTS methods with Protobuf
// replies. It isolates each attempt's output and returns the winning reply,
// response headers, trailers and peer information. Calls with custom options
// run once because those options can carry caller-owned output pointers.
// As with [Retry], only Unavailable is worth a backup call by default, so a
// definite failure such as NotFound or InvalidArgument ends the hedge; set
// h.Retryable to choose otherwise.
func Hedge(h resil.Hedge) Client {
	var methods methodCache
	h.Retryable = retryable(h.Retryable)
	return Client{Unary: func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		message, ok := reply.(proto.Message)
		if !ok || methods.level(method) != descriptorpb.MethodOptions_NO_SIDE_EFFECTS || !grpcOptions(opts) {
			return invoke(ctx, method, req, reply, cc, opts...)
		}
		opts, finish := finishOptions(opts)
		newReply := message.ProtoReflect().Type().New
		type attempt struct {
			reply  proto.Message
			commit []func()
		}
		winner, err := h.Get(ctx, func(ctx context.Context) (attempt, error) {
			r := attempt{reply: newReply().Interface()}
			options := slices.Clone(opts)
			for i, option := range options {
				switch o := option.(type) {
				case grpc.HeaderCallOption:
					options[i] = capture(o.HeaderAddr, grpc.Header, &r.commit)
				case *grpc.HeaderCallOption:
					options[i] = capture(o.HeaderAddr, grpc.Header, &r.commit)
				case grpc.TrailerCallOption:
					options[i] = capture(o.TrailerAddr, grpc.Trailer, &r.commit)
				case *grpc.TrailerCallOption:
					options[i] = capture(o.TrailerAddr, grpc.Trailer, &r.commit)
				case grpc.PeerCallOption:
					options[i] = capture(o.PeerAddr, grpc.Peer, &r.commit)
				case *grpc.PeerCallOption:
					options[i] = capture(o.PeerAddr, grpc.Peer, &r.commit)
				}
			}
			return r, invoke(ctx, method, req, r.reply, cc, options...)
		})
		if err == nil {
			proto.Reset(message)
			proto.Merge(message, winner.reply)
		}
		for _, commit := range winner.commit {
			commit()
		}
		for _, fn := range finish {
			fn(err)
		}
		return err
	}}
}

func capture[T metadata.MD | peer.Peer](dst *T, option func(*T) grpc.CallOption, commits *[]func()) grpc.CallOption {
	var local T
	*commits = append(*commits, func() { *dst = local })
	return option(&local)
}

// finishOptions separates callbacks for the logical RPC from per-attempt options.
// A callback may release a resource that must remain live until all attempts finish.
func finishOptions(opts []grpc.CallOption) ([]grpc.CallOption, []func(error)) {
	var options []grpc.CallOption
	var callbacks []func(error)
	for i, opt := range opts {
		var callback func(error)
		switch o := opt.(type) {
		case grpc.OnFinishCallOption:
			callback = o.OnFinish
		case *grpc.OnFinishCallOption:
			callback = o.OnFinish
		default:
			if options != nil {
				options = append(options, opt)
			}
			continue
		}
		if options == nil {
			options = make([]grpc.CallOption, i, len(opts))
			copy(options, opts[:i])
		}
		callbacks = append(callbacks, callback)
	}
	if options == nil {
		return opts, nil
	}
	return options, callbacks
}

// A custom option can embed HeaderCallOption or another output option. Its
// promoted after method then writes through a pointer the middleware cannot
// redirect. Limit concurrent invocation to gRPC's own options.
func grpcOptions(opts []grpc.CallOption) bool {
	for _, opt := range opts {
		typ := reflect.TypeOf(opt)
		if typ == nil {
			return false
		}
		if typ.Kind() == reflect.Pointer {
			typ = typ.Elem()
		}
		if typ.PkgPath() != "google.golang.org/grpc" {
			return false
		}
	}
	return true
}
