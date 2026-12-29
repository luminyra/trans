package mw

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// Recover logs panics with a stack trace and returns a generic Internal status.
// A nil logger uses slog.Default. rpc.Options and rest.NewServer already
// recover and log panics around every interceptor, so a chain for them does
// not need it.
func Recover(logger *slog.Logger) Server {
	if logger == nil {
		logger = slog.Default()
	}
	return wrapServer(func(ctx context.Context, method string, _ bool, next func(context.Context) error) error {
		var result error
		if err := errs.Recover(func() { result = next(ctx) }); err != nil {
			logger.ErrorContext(ctx, "RPC handler panicked", "rpc.method", method, "err", err)
			return status.Error(codes.Internal, "internal server error")
		}
		return result
	})
}

// DeadlineConfig bounds unary and streaming RPC lifetimes.
type DeadlineConfig struct {
	// Default applies to unary calls without a deadline. The default is 10 seconds.
	Default time.Duration
	// Max caps the lifetime of every RPC. The default is 60 seconds.
	Max time.Duration
}

// Deadline sets missing unary deadlines and caps all RPC deadlines at Max.
// grpc.health.v1.Health methods keep their own deadlines, so a health
// Watch stream is not ended every Max.
func Deadline(cfg DeadlineConfig) Server {
	if cfg.Default <= 0 {
		cfg.Default = 10 * time.Second
	}
	if cfg.Max <= 0 {
		cfg.Max = time.Minute
	}
	return wrapServer(func(ctx context.Context, method string, stream bool, next func(context.Context) error) error {
		if healthMethod(method) {
			return next(ctx)
		}
		bound := cfg.Max
		deadline, ok := ctx.Deadline()
		if ok && time.Until(deadline) <= bound {
			return next(ctx)
		}
		if !ok && !stream {
			bound = min(cfg.Default, bound)
		}
		ctx, cancel := context.WithTimeout(ctx, bound)
		defer cancel()
		return next(ctx)
	})
}

// Limit limits the rate of incoming RPCs using l. grpc.health.v1.Health
// methods are not limited, so probes still succeed under load.
func Limit(l *resil.Limiter) Server {
	return wrapServer(func(ctx context.Context, method string, _ bool, next func(context.Context) error) error {
		if !healthMethod(method) {
			if err := l.Do(ctx, admitted); err != nil {
				return capacityError(err)
			}
		}
		return next(ctx)
	})
}

// LimitKeyed gives every caller its own rate limit with l, like [Limit].
// key names the caller of a call to the full method name, such as its
// address, its account or its tenant; a nil key uses [PeerIP]. A call for
// which key returns "" is not limited, so key can exempt trusted callers.
// Put it after the middleware that identifies the caller when key reads the
// caller from the context. grpc.health.v1.Health methods are not limited.
func LimitKeyed(l *resil.KeyedLimiter, key func(ctx context.Context, method string) string) Server {
	if key == nil {
		key = func(ctx context.Context, _ string) string { return PeerIP(ctx) }
	}
	return wrapServer(func(ctx context.Context, method string, _ bool, next func(context.Context) error) error {
		if healthMethod(method) {
			return next(ctx)
		}
		if k := key(ctx, method); k != "" {
			if err := l.Do(ctx, k, admitted); err != nil {
				return capacityError(err)
			}
		}
		return next(ctx)
	})
}

// PeerIP returns the IP address of the call's TCP peer, or "" for a call
// without one, such as over a Unix socket or in-process. For a call that the
// trans/rest gateway makes for an HTTP request, the peer is the HTTP client,
// after any trusted proxies. It is the default key of [LimitKeyed].
func PeerIP(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return ""
	}
	if addr, ok := p.Addr.(*net.TCPAddr); ok && addr != nil {
		return addr.AddrPort().Addr().Unmap().String()
	}
	return ""
}

// Bulkhead limits concurrent RPC handlers using b. grpc.health.v1.Health
// methods are not limited, so probes still succeed under load.
func Bulkhead(b *resil.Bulkhead) Server {
	return BulkheadWithRejection(b, nil)
}

// BulkheadWithRejection is like [Bulkhead], but returns rejection when the
// handler cannot start, including when the caller cancels while waiting.
// A nil rejection keeps the default behavior. Handler errors pass through.
func BulkheadWithRejection(b *resil.Bulkhead, rejection error) Server {
	return wrapServer(func(ctx context.Context, method string, _ bool, next func(context.Context) error) error {
		if healthMethod(method) {
			return next(ctx)
		}
		// The handler's error stays apart from b's: it may be the rejection
		// of a dependency.
		var handlerErr error
		if err := b.Do(ctx, func(ctx context.Context) error {
			handlerErr = next(ctx)
			return nil
		}); err != nil {
			if rejection != nil {
				return rejection
			}
			return capacityError(err)
		}
		return handlerErr
	})
}

// healthMethod reports whether method belongs to the gRPC health service,
// which probes call and which no middleware should reject.
func healthMethod(method string) bool {
	return strings.HasPrefix(method, "/grpc.health.v1.Health/")
}

// admitted is the operation run by a limiter. The handler runs after it, so
// that its errors are not taken for the limiter's.
func admitted(context.Context) error { return nil }

// capacityError turns a rejection by a limiter or bulkhead into
// ResourceExhausted.
func capacityError(err error) error {
	if errors.Is(err, resil.ErrRejected) {
		return status.Error(codes.ResourceExhausted, "RPC capacity exhausted")
	}
	return err
}

// Authenticate verifies the Authorization metadata value and passes the
// authenticated context to the handler. Public methods declared with
// (trans.v1.access) and grpc.health.v1.Health methods bypass verification.
// An error from fn with a Forbidden() bool method that returns true, such
// as seal.ErrForbidden, maps to PermissionDenied. An error that says the
// credential could not be checked maps to Unavailable, so a client retries
// instead of signing its user out: one with an HTTPStatus() int method that
// returns a 5xx status, such as seal.ErrKeysUnavailable, or a context error
// while the call's own context is still live. When the call's context has
// ended, its Canceled or DeadlineExceeded status is returned. Every other
// error maps to Unauthenticated. The status message stays generic, and the
// returned error wraps fn's error for errors.Is and for logs, such as the
// records of [Log]. A request without the value reaches fn with "", and more
// than one value fails with Unauthenticated before fn runs, as in [Identify].
func Authenticate(fn func(context.Context, string) (context.Context, error)) Server {
	return wrapServer(func(ctx context.Context, method string, _ bool, next func(context.Context) error) error {
		if accessOf(method).public {
			return next(ctx)
		}
		values := metadata.ValueFromIncomingContext(ctx, "authorization")
		if len(values) > 1 {
			return status.Error(codes.Unauthenticated, "unauthenticated")
		}
		var authorization string
		if len(values) == 1 {
			authorization = values[0]
		}
		verified, err := fn(ctx, authorization)
		if err == nil {
			return next(verified)
		}
		return authenticationFailure(ctx, err)
	})
}

// Identify passes the Authorization metadata value to fn on every method,
// public ones included, and continues with the context fn returns. Use it
// instead of [Authenticate] when public methods still need to know their
// caller, for example to limit requests per account or to accept an optional
// credential, and leave method access to [Authorize].
//
// A request without the value reaches fn with "", so fn decides whether an
// anonymous call may go on. More than one value fails with Unauthenticated
// before fn runs. Errors from fn return unchanged, so fn chooses their status;
// return a gRPC status or a trans error rather than a diagnostic.
func Identify(fn func(context.Context, string) (context.Context, error)) Server {
	return wrapServer(func(ctx context.Context, _ string, _ bool, next func(context.Context) error) error {
		values := metadata.ValueFromIncomingContext(ctx, "authorization")
		if len(values) > 1 {
			return status.Error(codes.Unauthenticated, "unauthenticated")
		}
		var authorization string
		if len(values) == 1 {
			authorization = values[0]
		}
		identified, err := fn(ctx, authorization)
		if err != nil {
			return err
		}
		return next(identified)
	})
}

// MapErrors passes each error a handler returns through fn, so an API can
// turn its domain errors into public ones in one place instead of in every
// method. fn sees only non-nil errors and returns the error to send, or
// the same error to leave it alone. Put MapErrors innermost, after
// [Log], so the log records the code the client receives.
func MapErrors(fn func(error) error) Server {
	return wrapServer(func(ctx context.Context, _ string, _ bool, next func(context.Context) error) error {
		if err := next(ctx); err != nil {
			return fn(err)
		}
		return nil
	})
}

// authenticationFailure maps an error from a credential check to a status
// that keeps the error as its cause.
func authenticationFailure(ctx context.Context, err error) error {
	code := codes.Unauthenticated
	if f, ok := errors.AsType[interface {
		error
		Forbidden() bool
	}](err); ok && f.Forbidden() {
		code = codes.PermissionDenied
	} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		code = codes.Unavailable
		if ctx.Err() != nil {
			code = status.FromContextError(ctx.Err()).Code()
		}
	} else if s, ok := errors.AsType[interface {
		error
		HTTPStatus() int
	}](err); ok && s.HTTPStatus() >= 500 {
		code = codes.Unavailable
	}
	return accessError{code: code, cause: err}
}

// accessError is a failed credential check. Its status has a generic
// message; Error and Unwrap expose the cause locally.
type accessError struct {
	code  codes.Code
	cause error
}

func (e accessError) Error() string { return e.message() + ": " + e.cause.Error() }
func (e accessError) Unwrap() error { return e.cause }

// GRPCStatus returns the status for the caller, without the cause.
func (e accessError) GRPCStatus() *status.Status { return status.New(e.code, e.message()) }

func (e accessError) message() string {
	switch e.code {
	case codes.PermissionDenied:
		return "permission denied"
	case codes.Unavailable:
		return "authentication unavailable"
	case codes.Canceled:
		return "canceled"
	case codes.DeadlineExceeded:
		return "deadline exceeded"
	}
	return "unauthenticated"
}

// Skip bypasses s for the listed full RPC method names.
func Skip(s Server, methods ...string) Server {
	excluded := slices.Clone(methods)
	var wrapped Server
	if s.Unary != nil {
		wrapped.Unary = func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if slices.Contains(excluded, info.FullMethod) {
				return handler(ctx, req)
			}
			return s.Unary(ctx, req, info, handler)
		}
	}
	if s.Stream != nil {
		wrapped.Stream = func(impl any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if slices.Contains(excluded, info.FullMethod) {
				return handler(impl, ss)
			}
			return s.Stream(impl, ss, info, handler)
		}
	}
	return wrapped
}
