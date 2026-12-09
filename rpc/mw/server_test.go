package mw_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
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
					return ctx, fmt.Errorf("auth: %w", errs.New("private scope", errs.Code.Attr("SEAL_FORBIDDEN")))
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
				if status.Code(err) != tc.code || (err != nil && strings.Contains(err.Error(), "diagnostics")) {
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
