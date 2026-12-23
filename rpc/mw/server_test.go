package mw_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/descriptorpb"
)

const method = "/mwtest.v1.Orders/Get"

type serverStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s serverStream) Context() context.Context { return s.ctx }

func serverCall(m mw.Server, stream bool, ctx context.Context, method string, next func(context.Context) error) error {
	if stream {
		return m.Stream(nil, serverStream{ctx: ctx}, &grpc.StreamServerInfo{FullMethod: method}, func(_ any, s grpc.ServerStream) error { return next(s.Context()) })
	}
	_, err := m.Unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, _ any) (any, error) { return nil, next(ctx) })
	return err
}

func TestRecoverAndAuthenticate(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint("stream=", stream), func(t *testing.T) {
			var log bytes.Buffer
			m := mw.Recover(slog.New(slog.NewJSONHandler(&log, nil)))
			err := serverCall(m, stream, t.Context(), method, func(context.Context) error { panic("private detail") })
			if status.Code(err) != codes.Internal || strings.Contains(err.Error(), "private") ||
				!strings.Contains(log.String(), "stacktrace") || !strings.Contains(log.String(), method) {
				t.Fatalf("recover: %v, log %s", err, log.String())
			}
			original := errors.New("handler failure")
			if got := serverCall(mw.Recover(nil), stream, t.Context(), method, func(context.Context) error { return original }); got != original {
				t.Fatal(got)
			}
			type key struct{}
			auth := mw.Authenticate(func(ctx context.Context, token string) (context.Context, error) {
				switch token {
				case "Bearer ok":
					return context.WithValue(ctx, key{}, true), nil
				case "no scope":
					return ctx, fmt.Errorf("auth: %w", forbiddenError{})
				default:
					return nil, errors.New("token diagnostics")
				}
			})
			for _, tc := range []struct {
				headers []string
				code    codes.Code
			}{
				{nil, codes.Unauthenticated}, {[]string{"no scope"}, codes.PermissionDenied}, {[]string{"Bearer ok"}, codes.OK}, {[]string{"Bearer ok", "duplicate"}, codes.Unauthenticated},
			} {
				ctx := metadata.NewIncomingContext(t.Context(), metadata.MD{"authorization": tc.headers})
				err := serverCall(mw.Skip(auth, "/health/check"), stream, ctx, method, func(c context.Context) error {
					if c.Value(key{}) != true {
						t.Fatal("missing principal")
					}
					return nil
				})
				if status.Code(err) != tc.code || strings.Contains(status.Convert(err).Message(), "diagnostics") {
					t.Fatalf("authentication status = %s, want %s", status.Code(err), tc.code)
				}
			}
			if err := serverCall(mw.Skip(auth, "/health/check"), stream, t.Context(), "/health/check", func(context.Context) error { return original }); err != original {
				t.Fatal(err)
			}
		})
	}
	unary, streams := mw.ServerChain(mw.Skip(mw.Server{}, "/health/check"), mw.Recover(nil))
	if len(unary) != 1 || len(streams) != 1 {
		t.Fatal("nil interceptors included in chain")
	}
}

// Like Identify, Authenticate rejects more than one authorization value
// before fn runs, even when fn accepts an anonymous call.
func TestAuthenticateDuplicate(t *testing.T) {
	called := false
	auth := mw.Authenticate(func(ctx context.Context, _ string) (context.Context, error) {
		called = true
		return ctx, nil
	})
	ctx := metadata.NewIncomingContext(t.Context(), metadata.MD{"authorization": {"Bearer a", "Bearer b"}})
	for _, stream := range []bool{false, true} {
		err := serverCall(auth, stream, ctx, method, func(context.Context) error { return nil })
		if status.Code(err) != codes.Unauthenticated || called {
			t.Fatalf("stream=%v: %v, fn called %v", stream, err, called)
		}
	}
}

func TestIdentify(t *testing.T) {
	type key struct{}
	rejected := status.Error(codes.Unauthenticated, "bad credential")
	identify := mw.Identify(func(ctx context.Context, authorization string) (context.Context, error) {
		switch authorization {
		case "":
			return ctx, nil
		case "Bearer ok":
			return context.WithValue(ctx, key{}, "caller"), nil
		default:
			return nil, rejected
		}
	})
	for _, stream := range []bool{false, true} {
		for _, tc := range []struct {
			headers []string
			caller  any
			err     error
			code    codes.Code
		}{
			{nil, nil, nil, codes.OK},
			{[]string{"Bearer ok"}, "caller", nil, codes.OK},
			{[]string{"Bearer bad"}, nil, rejected, codes.Unauthenticated},
			{[]string{"Bearer ok", "Bearer ok"}, nil, nil, codes.Unauthenticated},
		} {
			ctx := metadata.NewIncomingContext(t.Context(), metadata.MD{"authorization": tc.headers})
			called := false
			// Unlike Authenticate, Identify runs on the public health method too.
			err := serverCall(identify, stream, ctx, "/grpc.health.v1.Health/Check", func(c context.Context) error {
				called = true
				if c.Value(key{}) != tc.caller {
					t.Errorf("%v: caller %v, want %v", tc.headers, c.Value(key{}), tc.caller)
				}
				return nil
			})
			if status.Code(err) != tc.code || (tc.err != nil && err != tc.err) || called != (tc.code == codes.OK) {
				t.Errorf("stream=%v %v: err %v, called %v", stream, tc.headers, err, called)
			}
		}
	}
}

func TestMapErrors(t *testing.T) {
	missing := errors.New("order missing")
	public := status.Error(codes.NotFound, "Order not found.")
	m := mw.MapErrors(func(err error) error {
		if errors.Is(err, missing) {
			return public
		}
		return err
	})
	other := errors.New("database down")
	for _, stream := range []bool{false, true} {
		for _, tc := range []struct{ returned, want error }{
			{nil, nil}, {fmt.Errorf("get: %w", missing), public}, {other, other},
		} {
			if got := serverCall(m, stream, t.Context(), method, func(context.Context) error { return tc.returned }); got != tc.want {
				t.Errorf("stream=%v: %v became %v, want %v", stream, tc.returned, got, tc.want)
			}
		}
	}
}

func TestServerDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			stream         bool
			cfg            mw.DeadlineConfig
			existing, want time.Duration
		}{
			{false, mw.DeadlineConfig{}, 0, 10 * time.Second}, {true, mw.DeadlineConfig{}, 0, time.Minute},
			{false, mw.DeadlineConfig{}, time.Millisecond, time.Millisecond}, {true, mw.DeadlineConfig{}, time.Millisecond, time.Millisecond},
			{false, mw.DeadlineConfig{Max: time.Second}, time.Hour, time.Second}, {true, mw.DeadlineConfig{Max: time.Second}, time.Hour, time.Second},
			{false, mw.DeadlineConfig{Default: time.Hour, Max: time.Second}, 0, time.Second},
		} {
			ctx := t.Context()
			if tc.existing > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.existing)
				defer cancel()
			}
			err := serverCall(mw.Deadline(tc.cfg), tc.stream, ctx, method, func(c context.Context) error {
				deadline, ok := c.Deadline()
				if !ok || time.Until(deadline) != tc.want {
					t.Errorf("%+v: %s", tc, time.Until(deadline))
				}
				<-c.Done()
				return c.Err()
			})
			if err != context.DeadlineExceeded {
				t.Fatal(err)
			}
		}
	})
}

type httpStatusError int

func (e httpStatusError) Error() string   { return fmt.Sprintf("status %d", int(e)) }
func (e httpStatusError) HTTPStatus() int { return int(e) }

// A failed credential check keeps its cause locally and reports whether the
// caller can retry.
func TestAuthenticationFailureCause(t *testing.T) {
	protected := registerAccessFixture(t, map[string]*descriptorpb.MethodOptions{"Lookup": accessOption(accessMessage(false, "orders.read"))})
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		name  string
		ctx   context.Context
		cause error
		code  codes.Code
	}{
		{"invalid token", t.Context(), httpStatusError(401), codes.Unauthenticated},
		{"plain error", t.Context(), errors.New("jwks: bad signature"), codes.Unauthenticated},
		{"key source down", t.Context(), fmt.Errorf("jwks fetch: %w", httpStatusError(503)), codes.Unavailable},
		{"internal failure", t.Context(), httpStatusError(500), codes.Unavailable},
		{"dependency timeout", t.Context(), fmt.Errorf("jwks fetch: %w", context.DeadlineExceeded), codes.Unavailable},
		{"caller canceled", ended, fmt.Errorf("jwks fetch: %w", context.Canceled), codes.Canceled},
		{"forbidden", t.Context(), forbiddenError{}, codes.PermissionDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			auth := mw.Authenticate(func(ctx context.Context, _ string) (context.Context, error) { return nil, tc.cause })
			check := mw.Authorize(func(context.Context, ...string) error { return tc.cause })
			for _, m := range []mw.Server{auth, check} {
				err := serverCall(m, false, tc.ctx, "/"+protected+"/Lookup", func(context.Context) error { return nil })
				st := status.Convert(err)
				if st.Code() != tc.code || !errors.Is(err, tc.cause) || strings.Contains(st.Message(), tc.cause.Error()) ||
					!strings.Contains(err.Error(), tc.cause.Error()) {
					t.Fatalf("error = %v, status %v", err, st)
				}
			}
		})
	}
}

func TestHealthBypassesCapacityAndDeadline(t *testing.T) {
	const health = "/grpc.health.v1.Health/Check"
	b, err := resil.NewBulkhead(resil.BulkheadConfig{MaxConcurrent: 1})
	if err != nil {
		t.Fatal(err)
	}
	l, err := resil.NewLimiter(resil.LimiterConfig{Rate: 1, Burst: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []mw.Server{mw.Bulkhead(b), mw.Limit(l)} {
		err := serverCall(m, false, t.Context(), method, func(context.Context) error {
			if err := serverCall(m, false, t.Context(), method, func(context.Context) error { return nil }); status.Code(err) != codes.ResourceExhausted {
				t.Fatalf("not saturated: %v", err)
			}
			return serverCall(m, false, t.Context(), health, func(context.Context) error { return nil })
		})
		if err != nil {
			t.Fatalf("health check rejected: %v", err)
		}
	}
	deadline := mw.Deadline(mw.DeadlineConfig{Max: time.Second})
	for _, stream := range []bool{false, true} {
		_ = serverCall(deadline, stream, t.Context(), "/grpc.health.v1.Health/Watch", func(ctx context.Context) error {
			if _, ok := ctx.Deadline(); ok {
				t.Fatal("health call has a deadline")
			}
			return nil
		})
	}
}

// A handler that fails because a dependency's circuit is open, or because its
// own limiter is full, is not a rejection by the middleware around it.
func TestCapacityKeepsHandlerErrors(t *testing.T) {
	l, err := resil.NewLimiter(resil.LimiterConfig{Rate: 1e6, Burst: 10})
	if err != nil {
		t.Fatal(err)
	}
	keyed, err := resil.NewKeyedLimiter(resil.LimiterConfig{Rate: 1e6, Burst: 10}, 10)
	if err != nil {
		t.Fatal(err)
	}
	b, err := resil.NewBulkhead(resil.BulkheadConfig{MaxConcurrent: 1})
	if err != nil {
		t.Fatal(err)
	}
	for name, m := range map[string]mw.Server{
		"Limit": mw.Limit(l), "Bulkhead": mw.Bulkhead(b),
		"LimitKeyed": mw.LimitKeyed(keyed, func(context.Context, string) string { return "key" }),
	} {
		for _, stream := range []bool{false, true} {
			for _, want := range []error{resil.ErrOpen, resil.ErrFull, resil.ErrLimited} {
				got := serverCall(m, stream, t.Context(), method, func(context.Context) error { return want })
				if got != want {
					t.Errorf("%s, stream %v: handler returned %v, caller got %v", name, stream, want, got)
				}
			}
		}
	}
}

func TestCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, stream := range []bool{false, true} {
			l, err := resil.NewLimiter(resil.LimiterConfig{Rate: 1})
			if err != nil {
				t.Fatal(err)
			}
			b, err := resil.NewBulkhead(resil.BulkheadConfig{MaxConcurrent: 1, MaxWait: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range []mw.Server{mw.Limit(l), mw.Bulkhead(b)} {
				ok := func(context.Context) error { return nil }
				err := serverCall(m, stream, t.Context(), method, func(context.Context) error {
					err := serverCall(m, stream, t.Context(), method, ok)
					if status.Code(err) != codes.ResourceExhausted {
						t.Fatalf("capacity: %v", err)
					}
					return nil
				})
				if err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				if err := serverCall(m, stream, ctx, method, ok); !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
			}
		}
	})
}

func TestPropagation(t *testing.T) {
	for _, stream := range []bool{false, true} {
		for _, existing := range []bool{false, true} {
			ctx := t.Context()
			if existing {
				ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("x-request-id", "first", "x-tenant", "one", "x-route", "a", "x-route", "b", "unselected", "drop"))
			}
			err := serverCall(mw.Propagate("X-Route"), stream, ctx, method, func(c context.Context) error {
				ids := metadata.ValueFromIncomingContext(c, "x-request-id")
				if len(ids) != 1 || (existing && ids[0] != "first") || (!existing && (len(ids[0]) != 36 || ids[0][14] != '7' || !strings.ContainsRune("89ab", rune(ids[0][19])))) {
					t.Fatalf("request ID: %v", ids)
				}
				for _, s := range []bool{false, true} {
					out := c
					if existing {
						out = metadata.AppendToOutgoingContext(c, "extra", "keep", "x-request-id", "replace")
					}
					err := clientCall(mw.PropagateOutgoing(), s, out, method, nil, func(ctx context.Context, _ ...grpc.CallOption) error {
						md, _ := metadata.FromOutgoingContext(ctx)
						if !slices.Equal(md.Get("x-request-id"), ids) || len(md.Get("unselected")) != 0 || len(md.Get("x-tenant")) != 0 || (existing && (!slices.Equal(md.Get("extra"), []string{"keep"}) || !slices.Equal(md.Get("x-route"), []string{"a", "b"}))) {
							t.Fatalf("outgoing: %v", md)
						}
						return nil
					})
					if err != nil {
						t.Fatal(err)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		err := clientCall(mw.PropagateOutgoing(), stream, t.Context(), method, nil, func(ctx context.Context, _ ...grpc.CallOption) error {
			if md, _ := metadata.FromOutgoingContext(ctx); len(md) != 0 {
				t.Fatal(md)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("x-tenant", "one"))
		err = serverCall(mw.Propagate("x-tenant"), stream, ctx, method, func(c context.Context) error {
			return clientCall(mw.PropagateOutgoing(), stream, c, method, nil, func(ctx context.Context, _ ...grpc.CallOption) error {
				md, _ := metadata.FromOutgoingContext(ctx)
				if !slices.Equal(md.Get("x-tenant"), []string{"one"}) {
					t.Fatal("explicit tenant header was not propagated")
				}
				return nil
			})
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// forbiddenError is forbidden as seal.ErrForbidden is, without seal.
type forbiddenError struct{}

func (forbiddenError) Error() string   { return "private scope" }
func (forbiddenError) Forbidden() bool { return true }

func withPeer(ctx context.Context, addr net.Addr) context.Context {
	return peer.NewContext(ctx, &peer.Peer{Addr: addr})
}

func TestLimitKeyed(t *testing.T) {
	ok := func(context.Context) error { return nil }
	alice := withPeer(t.Context(), net.TCPAddrFromAddrPort(netip.MustParseAddrPort("192.0.2.1:4242")))
	aliceAgain := withPeer(t.Context(), net.TCPAddrFromAddrPort(netip.MustParseAddrPort("[::ffff:192.0.2.1]:5000")))
	bob := withPeer(t.Context(), net.TCPAddrFromAddrPort(netip.MustParseAddrPort("[2001:db8::2]:4242")))
	unix := withPeer(t.Context(), &net.UnixAddr{Name: "/run/orders.sock", Net: "unix"})
	for _, stream := range []bool{false, true} {
		l, err := resil.NewKeyedLimiter(resil.LimiterConfig{Rate: 1, Per: time.Hour}, 16)
		if err != nil {
			t.Fatal(err)
		}
		m := mw.LimitKeyed(l, nil)
		for i, tc := range []struct {
			ctx    context.Context
			method string
			want   codes.Code
		}{
			{alice, method, codes.OK},
			{aliceAgain, method, codes.ResourceExhausted},
			{bob, method, codes.OK},
			{alice, "/grpc.health.v1.Health/Check", codes.OK},
			{unix, method, codes.OK},
			{unix, method, codes.OK},
			{t.Context(), method, codes.OK},
		} {
			if got := status.Code(serverCall(m, stream, tc.ctx, tc.method, ok)); got != tc.want {
				t.Errorf("stream=%v call %d: %v, want %v", stream, i, got, tc.want)
			}
		}
		ctx, cancel := context.WithCancel(bob)
		cancel()
		if err := serverCall(m, stream, ctx, method, ok); !errors.Is(err, context.Canceled) {
			t.Errorf("canceled: %v", err)
		}
	}

	l, err := resil.NewKeyedLimiter(resil.LimiterConfig{Rate: 1, Per: time.Hour}, 16)
	if err != nil {
		t.Fatal(err)
	}
	var methods []string
	byTenant := mw.LimitKeyed(l, func(ctx context.Context, method string) string {
		methods = append(methods, method)
		if values := metadata.ValueFromIncomingContext(ctx, "x-tenant"); len(values) == 1 {
			return values[0]
		}
		return ""
	})
	shop := metadata.NewIncomingContext(t.Context(), metadata.Pairs("x-tenant", "shop"))
	if err := serverCall(byTenant, false, shop, method, ok); err != nil {
		t.Fatal(err)
	}
	if err := serverCall(byTenant, false, shop, method, ok); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("second call: %v", err)
	}
	if err := serverCall(byTenant, false, t.Context(), method, ok); err != nil {
		t.Fatalf("exempt call: %v", err)
	}
	if len(methods) != 3 || methods[0] != method {
		t.Errorf("key saw %q", methods)
	}
}

func TestPeerIP(t *testing.T) {
	for want, ctx := range map[string]context.Context{
		"192.0.2.1":   withPeer(t.Context(), net.TCPAddrFromAddrPort(netip.MustParseAddrPort("[::ffff:192.0.2.1]:1"))),
		"2001:db8::1": withPeer(t.Context(), net.TCPAddrFromAddrPort(netip.MustParseAddrPort("[2001:db8::1]:1"))),
		"":            t.Context(),
	} {
		if got := mw.PeerIP(ctx); got != want {
			t.Errorf("PeerIP = %q, want %q", got, want)
		}
	}
	if got := mw.PeerIP(withPeer(t.Context(), (*net.TCPAddr)(nil))); got != "" {
		t.Errorf("nil TCP address: %q", got)
	}
}
