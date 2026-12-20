package trans

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/luminyra/resil"
)

// Limit returns middleware that limits the rate of requests with l. A
// request waits for a token up to l's MaxWait, and less if its context ends
// sooner; a request that gets none is answered with a 429 problem, and one
// whose client goes away while it waits with the context's problem. Wrap a
// router or a single route, and leave probes outside, so that they still
// succeed under load.
func Limit(l *resil.Limiter) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if err := l.Do(r.Context(), admitted); err != nil {
				rejectRequest(w, r, err, http.StatusTooManyRequests)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// LimitKeyed returns middleware that gives every caller its own rate limit
// with l. key names the caller of a request, such as its client address,
// account or API key; a nil key uses [RemoteIP]. A request for which key
// returns "" is not limited, so key can exempt trusted callers. Behind a
// reverse proxy, put [TrustProxies] first, so that RemoteIP sees the client
// rather than the proxy. Rejections are answered like those of [Limit].
func LimitKeyed(l *resil.KeyedLimiter, key func(*http.Request) string) Middleware {
	if key == nil {
		key = RemoteIP
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if k := key(r); k != "" {
				if err := l.Do(r.Context(), k, admitted); err != nil {
					rejectRequest(w, r, err, http.StatusTooManyRequests)
					return
				}
			}
			next.ServeHTTP(w, r)
		})
	}
}

// RemoteIP returns the IP address of r's RemoteAddr without the port, or
// RemoteAddr itself when it has none, such as for a Unix socket. It is the
// default key of [LimitKeyed]. Note that one IPv6 client often controls a
// whole /64 prefix; key by the prefix where that matters.
func RemoteIP(r *http.Request) string {
	if host, _, err := net.SplitHostPort(r.RemoteAddr); err == nil {
		return host
	}
	return r.RemoteAddr
}

// Bulkhead returns middleware that caps the number of requests handled at
// once with b. A request waits for a free slot up to b's MaxWait; one that
// gets none is answered with a 503 problem. The slot is held until the
// handler returns, so streaming routes hold theirs for as long as the
// stream lasts; give them a bulkhead of their own.
func Bulkhead(b *resil.Bulkhead) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			err := b.Do(r.Context(), func(context.Context) error {
				next.ServeHTTP(w, r)
				return nil
			})
			if err != nil {
				rejectRequest(w, r, err, http.StatusServiceUnavailable)
			}
		})
	}
}

// admitted is the operation run by a limiter: the handler runs after it, so
// the closure does not escape for every request.
func admitted(context.Context) error { return nil }

// rejectRequest writes the problem for a request that a limiter or
// bulkhead turned away: status for a rejection, or the problem of the
// context that ended while the request waited.
func rejectRequest(w http.ResponseWriter, r *http.Request, err error, status int) {
	if errors.Is(err, resil.ErrRejected) {
		err = requestStatus(status)
	}
	WriteError(w, r, err)
}

// Timeout returns middleware that bounds each request at d. The handler
// gets a context that ends after d, or at the request's own deadline if that
// is sooner, so the calls it makes stop when the request is out of time.
// When the context ends, a read of the request body that is still blocked
// fails, so a client that stalls its upload cannot hold the handler; on
// HTTP/1 the connection is then closed after the response. A handler that
// returns after the deadline without starting a response gets a 504
// problem, the same as a [HandlerFunc] that returns the context's error.
//
// Timeout does not abandon a running handler, which must return when its
// context ends; unlike http.TimeoutHandler, it does not buffer the response.
// Leave long-lived streams, such as Server-Sent Events, outside it. Like
// [TrustProxies], it hands the pattern that a ServeMux inside sets back to
// the request of the middleware outside. A nonpositive d leaves requests
// alone.
func Timeout(d time.Duration) Middleware {
	return func(next http.Handler) http.Handler {
		if d <= 0 {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), d)
			defer cancel()
			response := trackResponse(w)
			stop := context.AfterFunc(ctx, func() { _ = http.NewResponseController(response).SetReadDeadline(time.Now()) })
			// Stop watching before cancel if the handler panics, so that an
			// outer Recover does not answer on a connection whose reads
			// were just cut off.
			defer stop()
			inner := r.WithContext(ctx)
			next.ServeHTTP(response, inner)
			// A ServeMux inside sets the pattern on the copy; hand it back
			// to the middleware outside.
			r.Pattern = inner.Pattern
			stop()
			// Ask the context, not stop, whether it ended: the handler can
			// see Done before the AfterFunc has started, and stop then still
			// reports that it stopped it.
			if ctx.Err() == nil || response.started {
				return
			}
			if r.ProtoMajor == 1 {
				response.Header().Set("Connection", "close")
			}
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				WriteError(response, r, context.DeadlineExceeded)
			}
		})
	}
}
