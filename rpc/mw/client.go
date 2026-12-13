package mw

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans/rpc/internal/outbound"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
)

// Upstream keeps the statuses of outgoing calls from reaching remote callers
// unless the server that produced them was filtered by a Luminyra endpoint,
// which marks them in the trailer. A handler can then return such an error
// as it is: rpc.Public reports a generic message without details, and
// replaces codes for which the remote caller is not responsible, such as
// Unauthenticated, with Internal. The error keeps the original status, so
// status.Code, errors.Is and errors.As see it in the handler.
//
// rpc.Dial installs Upstream outermost unless ClientOptions.TrustStatus is
// set. Add it first in the chain of a connection made another way, so that
// Retry, Breaker and Hedge still judge the original status.
func Upstream() Client {
	return Client{Unary: outbound.Unary, Stream: outbound.Stream}
}

// Timeout sets an end-to-end deadline on calls that have none. A nonpositive
// duration uses five seconds. A stream keeps its context until the RPC finishes.
func Timeout(d time.Duration) Client {
	if d <= 0 {
		d = 5 * time.Second
	}
	return Client{
		Unary: func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			if _, ok := ctx.Deadline(); !ok {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, d)
				defer cancel()
			}
			return invoke(ctx, method, req, reply, cc, opts...)
		},
		Stream: func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			if _, ok := ctx.Deadline(); ok {
				return streamer(ctx, desc, cc, method, opts...)
			}
			ctx, cancel := context.WithTimeout(ctx, d)
			opts = append(slices.Clone(opts), grpc.OnFinish(func(error) { cancel() }))
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil {
				cancel()
			}
			return stream, err
		},
	}
}

type methodCache struct {
	levels sync.Map
}

func (cache *methodCache) level(method string) descriptorpb.MethodOptions_IdempotencyLevel {
	if found, ok := cache.levels.Load(method); ok {
		return found.(descriptorpb.MethodOptions_IdempotencyLevel)
	}
	var level descriptorpb.MethodOptions_IdempotencyLevel
	if svc, name, ok := strings.Cut(strings.TrimPrefix(method, "/"), "/"); ok {
		d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(svc + "." + name))
		if m, ok := d.(protoreflect.MethodDescriptor); err == nil && ok {
			opts, _ := m.Options().(*descriptorpb.MethodOptions)
			level = opts.GetIdempotencyLevel()
		}
	}
	cache.levels.Store(method, level)
	return level
}

// Retry retries transient failures of idempotent unary methods. Unknown method
// descriptors, circuit rejections and errors marked with resil.Stop are final.
func Retry(r resil.Retry) Client {
	var methods methodCache
	r.Retryable = func(err error) bool {
		code := status.Code(err)
		return !errors.Is(err, resil.ErrRejected) && (code == codes.Unavailable || code == codes.ResourceExhausted)
	}
	return Client{Unary: func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		switch methods.level(method) {
		case descriptorpb.MethodOptions_NO_SIDE_EFFECTS, descriptorpb.MethodOptions_IDEMPOTENT:
		default:
			return invoke(ctx, method, req, reply, cc, opts...)
		}
		attemptOpts, finish := finishOptions(opts)
		err := r.Do(ctx, func(ctx context.Context) error { return invoke(ctx, method, req, reply, cc, attemptOpts...) })
		if cause := ctx.Err(); cause != nil && errors.Is(err, cause) {
			// An interrupted backoff also wraps the previous attempt's status.
			// The logical RPC stopped because its caller's context ended.
			err = errors.Join(status.FromContextError(cause).Err(), err)
		}
		for _, fn := range finish {
			fn(err)
		}
		return err
	}}
}

// Breaker tracks dependency failures separately for each target and RPC method.
// For streams it observes the final RPC status. Open circuits return Unavailable
// with a CIRCUIT_OPEN ErrorInfo detail and match resil.ErrOpen.
func Breaker(cfg resil.BreakerConfig) Client {
	type key struct{ target, method string }
	breakers := make(map[key]*resil.Breaker)
	var mu sync.Mutex
	cfg.IsFailure = func(err error) bool {
		switch status.Code(err) {
		case codes.Internal, codes.Unknown, codes.DeadlineExceeded, codes.Unavailable:
			return true
		}
		return false
	}
	lookup := func(cc *grpc.ClientConn, method string) (*resil.Breaker, error) {
		k := key{cc.Target(), method}
		mu.Lock()
		defer mu.Unlock()
		if b := breakers[k]; b != nil {
			return b, nil
		}
		b, err := resil.NewBreaker(cfg)
		if err == nil {
			breakers[k] = b
		}
		return b, err
	}
	denied, _ := status.New(codes.Unavailable, "circuit breaker is open").WithDetails(&errdetails.ErrorInfo{Reason: "CIRCUIT_OPEN", Domain: "trans.luminyra.dev"})
	mapped := func(err error) error {
		if errors.Is(err, resil.ErrOpen) {
			return outbound.Error{Err: errors.Join(err, denied.Err()), Public: codes.Unavailable}
		}
		return err
	}
	return Client{
		Unary: func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			b, err := lookup(cc, method)
			if err != nil {
				return err
			}
			return mapped(b.Do(ctx, func(ctx context.Context) error { return invoke(ctx, method, req, reply, cc, opts...) }))
		},
		Stream: func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			b, err := lookup(cc, method)
			if err != nil {
				return nil, err
			}
			// Hold this admission through stream completion. Invoke downstream
			// interceptors on the caller's goroutine, including their panic path.
			admitted := make(chan struct{})
			finished := make(chan error, 1)
			result := make(chan error, 1)
			go func() {
				result <- mapped(b.Do(ctx, func(context.Context) error {
					admitted <- struct{}{}
					select {
					case err := <-finished:
						return err
					case <-ctx.Done():
						select {
						case err := <-finished:
							return err
						default:
							return ctx.Err()
						}
					}
				}))
			}()
			select {
			case err := <-result:
				return nil, err
			case <-admitted:
			}
			var once sync.Once
			finish := func(err error) { once.Do(func() { finished <- err; <-result }) }
			// A panic or Goexit in streamer must release the admission.
			returned := false
			defer func() {
				if !returned {
					finish(status.Error(codes.Internal, "stream setup interrupted"))
				}
			}()
			// Capture terminal status before outer callbacks release the context.
			opts = append([]grpc.CallOption{grpc.OnFinish(finish)}, opts...)
			stream, err := streamer(ctx, desc, cc, method, opts...)
			returned = true
			if err != nil {
				finish(err)
			}
			return stream, err
		},
	}
}
