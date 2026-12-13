package mw_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans/rpc/internal/mwtest"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type clientStream struct {
	grpc.ClientStream
	ctx context.Context
}

func (s clientStream) Context() context.Context { return s.ctx }

func clientCall(m mw.Client, stream bool, ctx context.Context, method string, cc *grpc.ClientConn, call func(context.Context, ...grpc.CallOption) error) error {
	if stream {
		_, err := m.Stream(ctx, &grpc.StreamDesc{}, cc, method, func(c context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			if err := call(c, opts...); err != nil {
				return nil, err
			}
			return clientStream{ctx: c}, nil
		})
		return err
	}
	return m.Unary(ctx, method, nil, nil, cc, func(c context.Context, _ string, _, _ any, _ *grpc.ClientConn, opts ...grpc.CallOption) error {
		return call(c, opts...)
	})
}

type tokenSource func(context.Context) (string, error)

func (t tokenSource) Token(ctx context.Context) (string, error) { return t(ctx) }

func TestBearer(t *testing.T) {
	const token = "test-outgoing-credential"
	const prior = "test-original-credential"
	for _, stream := range []bool{false, true} {
		for _, ctx := range []context.Context{
			t.Context(),
			metadata.NewOutgoingContext(t.Context(), metadata.Pairs(
				"authorization", "Bearer "+prior, "authorization", "second", "x-request-id", "kept",
			)),
		} {
			calls := 0
			m := mw.Bearer(tokenSource(func(c context.Context) (string, error) {
				if c != ctx {
					t.Error("token source did not receive the RPC context")
				}
				calls++
				return token, nil
			}))
			existing, _ := metadata.FromOutgoingContext(ctx)
			err := clientCall(m, stream, ctx, method, nil, func(c context.Context, _ ...grpc.CallOption) error {
				md, _ := metadata.FromOutgoingContext(c)
				if !slices.Equal(md.Get("authorization"), []string{"Bearer " + token}) ||
					!slices.Equal(md.Get("x-request-id"), existing.Get("x-request-id")) {
					t.Error("bearer metadata did not replace authorization and preserve other metadata")
				}
				return nil
			})
			after, _ := metadata.FromOutgoingContext(ctx)
			if err != nil || calls != 1 || !slices.Equal(existing.Get("authorization"), after.Get("authorization")) {
				t.Fatal("bearer interceptor changed the original context or called its source more than once")
			}
		}
		cause := errors.New(token)
		m := mw.Bearer(tokenSource(func(context.Context) (string, error) { return "", cause }))
		err := clientCall(m, stream, t.Context(), method, nil, func(context.Context, ...grpc.CallOption) error {
			t.Error("RPC proceeded without a bearer token")
			return nil
		})
		if status.Code(err) != codes.Unauthenticated || status.Convert(err).Message() != "obtain bearer token" ||
			!errors.Is(err, cause) || strings.Contains(err.Error(), token) {
			t.Fatal("bearer token error lost its cause, exposed it, or returned the wrong status")
		}
	}
}

func TestTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, existing := range []time.Duration{0, time.Second} {
			ctx := t.Context()
			if existing > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, existing)
				defer cancel()
			}
			err := clientCall(mw.Timeout(0), false, ctx, method, nil, func(c context.Context, opts ...grpc.CallOption) error {
				deadline, ok := c.Deadline()
				want := existing
				if want == 0 {
					want = 5 * time.Second
				}
				if !ok || time.Until(deadline) != want {
					t.Fatalf("timeout %s", time.Until(deadline))
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	})
	// A stream, such as a subscription, keeps its context.
	if m := mw.Timeout(time.Second); m.Stream != nil {
		t.Fatal("Timeout bounds streams")
	}
}

func TestRetryMethodAndStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		transient := status.Error(codes.Unavailable, "offline")
		retry := mw.Retry(resil.Retry{Delay: time.Second})
		for _, tc := range []struct {
			method   string
			err      error
			attempts int
		}{
			{method, transient, 3}, {"/mwtest.v1.Orders/Reserve", status.Error(codes.ResourceExhausted, "capacity"), 1},
			{"/mwtest.v1.Orders/Create", transient, 1}, {"/other.Service/Missing", transient, 1}, {"malformed", transient, 1},
			{method, status.Error(codes.Internal, "internal"), 1}, {method, errors.Join(resil.ErrOpen, transient), 1}, {method, resil.Stop(transient), 1}, {method, nil, 1},
		} {
			n := 0
			start := time.Now()
			err := clientCall(retry, false, t.Context(), tc.method, nil, func(context.Context, ...grpc.CallOption) error { n++; return tc.err })
			if n != tc.attempts || !errors.Is(err, tc.err) || (tc.attempts == 3 && time.Since(start) != 3*time.Second) {
				t.Fatalf("%s %v: calls %d, err %v, duration %s", tc.method, tc.err, n, err, time.Since(start))
			}
		}
	})
	// The caller's classification replaces the default one, but circuit
	// rejections stay final.
	synctest.Test(t, func(t *testing.T) {
		custom := mw.Retry(resil.Retry{Delay: time.Second, Retryable: func(err error) bool { return status.Code(err) != codes.InvalidArgument }})
		for _, tc := range []struct {
			err      error
			attempts int
		}{
			{status.Error(codes.ResourceExhausted, "capacity"), 3},
			{status.Error(codes.Unavailable, "offline"), 3},
			{status.Error(codes.InvalidArgument, "bad"), 1},
			{errors.Join(resil.ErrOpen, status.Error(codes.Unavailable, "open")), 1},
		} {
			n := 0
			_ = clientCall(custom, false, t.Context(), method, nil, func(context.Context, ...grpc.CallOption) error { n++; return tc.err })
			if n != tc.attempts {
				t.Fatalf("%v: calls %d", tc.err, n)
			}
		}
	})
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("invalid retry accepted")
			}
		}()
		mw.Retry(resil.Retry{Attempts: -1})
	}()
	unary, streams := mw.ClientChain(mw.Client{}, mw.PropagateOutgoing(), mw.Retry(resil.Retry{}), mw.Hedge(resil.Hedge{}))
	if len(unary) != 3 || len(streams) != 1 {
		t.Fatal("incorrect chain expansion")
	}
}

func connection(t *testing.T, target string) *grpc.ClientConn {
	t.Helper()
	cc, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cc.Close() })
	return cc
}

func TestBreaker(t *testing.T) {
	cc := connection(t, "passthrough:///a")
	other := connection(t, "passthrough:///b")
	synctest.Test(t, func(t *testing.T) {
		for _, stream := range []bool{false, true} {
			for _, code := range []codes.Code{codes.Unavailable, codes.Internal, codes.Unknown, codes.DeadlineExceeded, codes.InvalidArgument, codes.ResourceExhausted} {
				m := mw.Breaker(resil.BreakerConfig{Failures: 1})
				fail := status.Error(code, "dependency")
				call := func(_ context.Context, opts ...grpc.CallOption) error {
					for _, opt := range opts {
						if o, ok := opt.(grpc.OnFinishCallOption); ok {
							o.OnFinish(fail)
							return nil
						}
					}
					return fail
				}
				err := clientCall(m, stream, t.Context(), method, cc, call)
				if !stream && err != fail || stream && err != nil {
					t.Fatalf("first: %v", err)
				}
				synctest.Wait()
				for _, k := range []struct {
					cc     *grpc.ClientConn
					method string
					open   bool
				}{
					{cc, method, code != codes.InvalidArgument && code != codes.ResourceExhausted},
					{other, method, false}, {cc, method + "Other", false},
				} {
					called := false
					err := clientCall(m, stream, t.Context(), k.method, k.cc, func(context.Context, ...grpc.CallOption) error { called = true; return fail })
					if k.open {
						st := status.Convert(err)
						if called || !errors.Is(err, resil.ErrRejected) || st.Code() != codes.Unavailable || st.Details()[0].(*errdetails.ErrorInfo).Reason != "CIRCUIT_OPEN" {
							t.Fatalf("circuit: %v", err)
						}
					} else if !called || err != fail {
						t.Fatalf("unrelated or healthy: %v", err)
					}
				}
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		if err := clientCall(mw.Breaker(resil.BreakerConfig{}), true, ctx, method, cc, func(context.Context, ...grpc.CallOption) error { return nil }); err != nil {
			t.Fatal(err)
		}
		cancel()
	})
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("invalid breaker accepted")
			}
		}()
		mw.Breaker(resil.BreakerConfig{Failures: -1})
	}()
	// The caller's failure classification is kept.
	m := mw.Breaker(resil.BreakerConfig{Failures: 1, IsFailure: func(err error) bool { return status.Code(err) == codes.NotFound }})
	notFound := status.Error(codes.NotFound, "missing")
	_ = clientCall(m, false, t.Context(), method, cc, func(context.Context, ...grpc.CallOption) error { return notFound })
	if err := clientCall(m, false, t.Context(), method, cc, func(context.Context, ...grpc.CallOption) error { return nil }); !errors.Is(err, resil.ErrOpen) {
		t.Fatalf("custom failure did not open the circuit: %v", err)
	}
}

func TestHedge(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, name := range []string{method, "/mwtest.v1.Orders/Reserve", "/mwtest.v1.Orders/Create"} {
			for _, pointers := range []bool{false, true} {
				m := mw.Hedge(resil.Hedge{Delay: time.Second})
				var n, finished atomic.Int32
				want := int32(1)
				if name == method {
					want = 2
				}
				response := &mwtest.Order{Id: "stale"}
				var header, trailer metadata.MD
				var remote peer.Peer
				opts := []grpc.CallOption{grpc.Header(&header), grpc.Trailer(&trailer), grpc.Peer(&remote), grpc.OnFinish(func(err error) {
					if err != nil {
						t.Error(err)
					}
					finished.Add(1)
				})}
				if pointers {
					h := opts[0].(grpc.HeaderCallOption)
					tr := opts[1].(grpc.TrailerCallOption)
					p := opts[2].(grpc.PeerCallOption)
					f := opts[3].(grpc.OnFinishCallOption)
					opts = []grpc.CallOption{&h, &tr, &p, &f}
				}
				invoke := func(ctx context.Context, _ string, _, out any, _ *grpc.ClientConn, opts ...grpc.CallOption) error {
					attempt := n.Add(1)
					if want == 2 && attempt == 1 {
						<-ctx.Done()
					}
					id := fmt.Sprint(attempt)
					out.(*mwtest.Order).Id = id
					for _, opt := range opts {
						switch o := opt.(type) {
						case grpc.HeaderCallOption:
							*o.HeaderAddr = metadata.Pairs("attempt", id)
						case *grpc.HeaderCallOption:
							*o.HeaderAddr = metadata.Pairs("attempt", id)
						case grpc.TrailerCallOption:
							*o.TrailerAddr = metadata.Pairs("attempt", id)
						case *grpc.TrailerCallOption:
							*o.TrailerAddr = metadata.Pairs("attempt", id)
						case grpc.OnFinishCallOption:
							o.OnFinish(nil)
						case *grpc.OnFinishCallOption:
							o.OnFinish(nil)
						}
					}
					return ctx.Err()
				}
				err := m.Unary(t.Context(), name, &mwtest.Order{}, response, nil, invoke, opts...)
				if err != nil || n.Load() != want || finished.Load() != 1 || response.Id != fmt.Sprint(want) || !slices.Equal(header.Get("attempt"), []string{response.Id}) || !slices.Equal(header.Get("attempt"), trailer.Get("attempt")) {
					t.Fatalf("%s: calls %d, response %s, finish %d, err %v", name, n.Load(), response, finished.Load(), err)
				}
			}
		}
		err := mw.Hedge(resil.Hedge{}).Unary(t.Context(), method, nil, &mwtest.Order{}, nil, nil)
		if err == nil || !strings.Contains(err.Error(), "delay") {
			t.Fatal(err)
		}
	})
}

func TestRetryCompletesOneRPC(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		var finishes, calls int
		down := status.Error(codes.Unavailable, "offline")
		end := grpc.OnFinish(func(err error) {
			finishes++
			if status.Code(err) != codes.DeadlineExceeded {
				t.Errorf("final status %v", err)
			}
		})
		err := mw.Retry(resil.Retry{Delay: 2 * time.Second}).Unary(ctx, method, nil, nil, nil, func(_ context.Context, _ string, _, _ any, _ *grpc.ClientConn, opts ...grpc.CallOption) error {
			calls++
			for _, opt := range opts {
				if cb, ok := opt.(grpc.OnFinishCallOption); ok {
					cb.OnFinish(down)
				}
			}
			return down
		}, end, grpc.WaitForReady(true))
		if calls != 1 || finishes != 1 || !errors.Is(err, down) || !errors.Is(err, context.DeadlineExceeded) || status.Code(err) != codes.DeadlineExceeded {
			t.Fatal(calls, finishes, err)
		}
	})
}

func TestBreakerSeesStatusBeforeTimeoutCleanup(t *testing.T) {
	cc := connection(t, "passthrough:///inventory")
	synctest.Test(t, func(t *testing.T) {
		// An outer interceptor that ends the stream's context when it
		// finishes, as a per-stream timeout does.
		timeout := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			ctx, cancel := context.WithTimeout(ctx, time.Minute)
			return streamer(ctx, desc, cc, method, append(slices.Clone(opts), grpc.OnFinish(func(error) { cancel() }))...)
		}
		breaker := mw.Breaker(resil.BreakerConfig{Failures: 1})
		var finish []func(error)
		_, err := timeout(t.Context(), &grpc.StreamDesc{}, cc, method, func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return breaker.Stream(ctx, desc, cc, method, func(c context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
				for _, opt := range opts {
					if f, ok := opt.(grpc.OnFinishCallOption); ok {
						finish = append(finish, f.OnFinish)
					}
				}
				return clientStream{ctx: c}, nil
			}, opts...)
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, f := range finish {
			f(status.Error(codes.Internal, "terminal error"))
			synctest.Wait()
		}
		err = clientCall(breaker, false, t.Context(), method, cc, func(context.Context, ...grpc.CallOption) error { t.Fatal("breaker accepted call"); return nil })
		if !errors.Is(err, resil.ErrOpen) {
			t.Fatal(err)
		}
	})
}

func TestStreamSetupPanicReachesCaller(t *testing.T) {
	m := mw.Breaker(resil.BreakerConfig{Failures: 1})
	cc := connection(t, "passthrough:///inventory")
	cause := errors.New("downstream panic")
	func() {
		defer func() {
			if p := recover(); p != cause {
				t.Fatalf("panic = %v", p)
			}
		}()
		m.Stream(t.Context(), &grpc.StreamDesc{}, cc, method, func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
			panic(cause)
		})
	}()
	if err := clientCall(m, false, t.Context(), method, cc, nil); !errors.Is(err, resil.ErrOpen) {
		t.Fatal(err)
	}
}

func TestHedgeLeavesCustomOutputOptionWithSingleCall(t *testing.T) {
	type captureHeader struct{ grpc.HeaderCallOption }
	synctest.Test(t, func(t *testing.T) {
		var header metadata.MD
		var calls atomic.Int32
		opt := captureHeader{grpc.Header(&header).(grpc.HeaderCallOption)}
		err := mw.Hedge(resil.Hedge{Delay: time.Second}).Unary(t.Context(), method, nil, &mwtest.Order{}, nil, func(_ context.Context, _ string, _, _ any, _ *grpc.ClientConn, opts ...grpc.CallOption) error {
			calls.Add(1)
			time.Sleep(2 * time.Second)
			*opts[0].(captureHeader).HeaderAddr = metadata.Pairs("replica", "west")
			return nil
		}, opt)
		if err != nil || calls.Load() != 1 || !slices.Equal(header.Get("replica"), []string{"west"}) {
			t.Fatal(err, calls.Load(), header)
		}
	})
}

type liveStream struct {
	grpc.ClientStream
	header metadata.MD
}

func (s liveStream) Header() (metadata.MD, error) { return s.header, nil }
func (liveStream) RecvMsg(any) error              { return nil }

// A long-lived stream releases the half-open probe once it receives
// headers or a message, so other streams are admitted while it runs.
func TestBreakerStreamProbe(t *testing.T) {
	cc := connection(t, "passthrough:///feed")
	for _, healthy := range []string{"header", "message"} {
		t.Run(healthy, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := mw.Breaker(resil.BreakerConfig{Failures: 1, Cooldown: time.Second})
				open := func(header metadata.MD, finish error) (grpc.ClientStream, error) {
					return m.Stream(t.Context(), &grpc.StreamDesc{ServerStreams: true}, cc, method, func(_ context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
						if finish != nil {
							for _, opt := range opts {
								if o, ok := opt.(grpc.OnFinishCallOption); ok {
									o.OnFinish(finish)
								}
							}
						}
						return liveStream{header: header}, nil
					})
				}
				if _, err := open(nil, status.Error(codes.Unavailable, "down")); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if _, err := open(nil, nil); !errors.Is(err, resil.ErrOpen) {
					t.Fatalf("circuit not open: %v", err)
				}
				time.Sleep(time.Second)
				probe, err := open(metadata.MD{}, nil)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := open(nil, nil); !errors.Is(err, resil.ErrOpen) {
					t.Fatalf("second probe admitted: %v", err)
				}
				if healthy == "header" {
					_, err = probe.Header()
				} else {
					err = probe.RecvMsg(nil)
				}
				if err != nil {
					t.Fatal(err)
				}
				for range 3 {
					if _, err := open(nil, nil); err != nil {
						t.Fatalf("stream rejected while the probe runs: %v", err)
					}
				}
			})
		})
	}
}

// A hedge ends on a definite failure instead of sending a backup call.
func TestHedgeStopsOnDefiniteFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			err   error
			calls int32
		}{
			{status.Error(codes.NotFound, "missing"), 1},
			{status.Error(codes.Unavailable, "offline"), 2},
		} {
			var calls atomic.Int32
			_ = mw.Hedge(resil.Hedge{Delay: time.Second}).Unary(t.Context(), method, nil, &mwtest.Order{}, nil, func(_ context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				calls.Add(1)
				return tc.err
			})
			synctest.Wait()
			if calls.Load() != tc.calls {
				t.Fatalf("%v: calls %d", tc.err, calls.Load())
			}
		}
	})
}

// A caller that ends its context with a cause of its own gets the context's
// status when the call reports that cause rather than ctx.Err().
func TestRetryCanceledWithCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		shutdown := errors.New("shutting down")
		// An attempt that ends with the cause itself, not with ctx.Err().
		ctx, cancel := context.WithCancelCause(t.Context())
		err := mw.Retry(resil.Retry{Delay: time.Second}).Unary(ctx, method, nil, nil, nil, func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			cancel(shutdown)
			return shutdown
		})
		if status.Code(err) != codes.Canceled || !errors.Is(err, shutdown) {
			t.Fatalf("err %v", err)
		}
	})
}
