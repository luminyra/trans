package client

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/luminyra/resil"
)

// Middleware wraps an http.RoundTripper, the outgoing counterpart of
// trans.Middleware.
type Middleware = func(http.RoundTripper) http.RoundTripper

// Chain wraps rt so that the first middleware is the outermost, like
// trans.Chain. A nil rt uses http.DefaultTransport. Use the result as an
// http.Client's Transport:
//
//	c := &http.Client{Transport: client.Chain(nil,
//		client.Retry(resil.Retry{}), client.Breaker(resil.BreakerConfig{}),
//		client.Timeout(2*time.Second))}
func Chain(rt http.RoundTripper, middleware ...Middleware) http.RoundTripper {
	if rt == nil {
		rt = http.DefaultTransport
	}
	for _, m := range slices.Backward(middleware) {
		rt = m(rt)
	}
	return rt
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// statusError represents a response by its status, for the classification
// functions of [Retry] and [Breaker].
type statusError int

func (e statusError) Error() string {
	return "HTTP " + strconv.Itoa(int(e)) + " " + http.StatusText(int(e))
}
func (e statusError) HTTPStatus() int { return int(e) }

// Timeout bounds each round trip at d, from sending the request to
// reading the end of the response body or closing it, like
// http.Client.Timeout. A request whose context ends sooner keeps its own
// deadline. When d runs out, the error matches resil.ErrTimeout as well as
// context.DeadlineExceeded, so that [Retry] can retry the attempt and
// [Breaker] count it, while a request its caller cancelled is
// neither. Put it inside Retry to bound each attempt, or outside to
// bound them all. A nonpositive d uses five seconds, like mw.Timeout in
// trans/rpc/mw. A 101 Switching Protocols response passes through
// unchanged: d bounds the handshake, and the upgraded connection in its
// writable Body outlives it.
func Timeout(d time.Duration) Middleware {
	if d <= 0 {
		d = 5 * time.Second
	}
	return func(next http.RoundTripper) http.RoundTripper {
		return roundTripFunc(func(r *http.Request) (*http.Response, error) {
			parent := r.Context()
			ctx, cancel := context.WithTimeoutCause(parent, d, resil.ErrTimeout)
			resp, err := next.RoundTrip(r.WithContext(ctx))
			if err != nil {
				cancel()
				return nil, timedOut(parent, ctx, d, err)
			}
			if resp.StatusCode == http.StatusSwitchingProtocols {
				// The caller owns the upgraded connection; the transport
				// has already detached it from the request's context.
				cancel()
				return resp, nil
			}
			resp.Body = &timeoutBody{ReadCloser: resp.Body, parent: parent, ctx: ctx, cancel: cancel, after: d}
			return resp, nil
		})
	}
}

// timedOut wraps err when the timeout's own deadline ended the round trip.
func timedOut(parent, ctx context.Context, d time.Duration, err error) error {
	if err == nil || err == io.EOF || parent.Err() != nil || context.Cause(ctx) != resil.ErrTimeout {
		return err
	}
	return &timeoutError{after: d, err: err}
}

type timeoutError struct {
	after time.Duration
	err   error
}

func (e *timeoutError) Error() string {
	return fmt.Sprintf("trans: timed out after %s: %v", e.after, e.err)
}
func (e *timeoutError) Is(target error) bool { return target == resil.ErrTimeout }
func (e *timeoutError) Unwrap() error        { return e.err }

// timeoutBody releases the timeout's context once the body is read or
// closed.
type timeoutBody struct {
	io.ReadCloser
	parent, ctx context.Context
	cancel      context.CancelFunc
	after       time.Duration
}

func (b *timeoutBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		err = timedOut(b.parent, b.ctx, b.after, err)
		b.cancel()
	}
	return n, err
}

func (b *timeoutBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	return err
}

// Retry retries round trips that failed transiently, waiting between
// attempts as r says. Only requests that can safely be sent again are
// retried: their method is GET, HEAD, OPTIONS, TRACE, PUT or DELETE, or they
// carry an Idempotency-Key or X-Idempotency-Key header, and they have no
// body or one that GetBody can replay, as http.NewRequest arranges for
// bytes and strings readers. Other requests make one attempt.
//
// By default, a transport error is transient unless the request's context
// ended, and so is a response with status 429, 502, 503 or 504. To choose
// otherwise, set r.Retryable; it receives the transport error, or for a
// response an error whose HTTPStatus() int method returns its status.
// Rejections matching resil.ErrRejected, such as from an open
// [Breaker] inside, and errors marked with resil.Stop are final.
//
// A Retry-After header in seconds or as an HTTP date replaces the backoff
// before the next attempt. If it asks for longer than r.MaxDelay
// (resil.DefaultMaxDelay when zero), or than the request's deadline allows,
// the response is returned as it is. Before a retry, the previous
// response's body is drained, up to 64 KiB, and closed, so its connection
// can be reused; the last response is returned unread. r.OnRetry, when set,
// is called before each wait. Retry panics if r is invalid.
func Retry(r resil.Retry) Middleware {
	if err := r.Validate(); err != nil {
		panic("trans: " + err.Error())
	}
	attempts := cmp.Or(r.Attempts, resil.DefaultAttempts)
	maxDelay := r.MaxDelay
	if maxDelay == 0 {
		maxDelay = max(resil.DefaultMaxDelay, cmp.Or(r.Delay, resil.DefaultDelay))
	}
	retryable := r.Retryable
	if retryable == nil {
		retryable = transientHTTP
	}
	return func(next http.RoundTripper) http.RoundTripper {
		return roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if attempts == 1 || !replayable(req) {
				return next.RoundTrip(req)
			}
			ctx := req.Context()
			attempt := req
			for n := 1; ; n++ {
				resp, err := next.RoundTrip(attempt)
				outcome := err
				if err == nil {
					outcome = statusError(resp.StatusCode)
				}
				if n >= attempts || ctx.Err() != nil || (err == nil && resp.StatusCode < 400) ||
					errors.Is(outcome, resil.ErrRejected) || resil.IsStop(outcome) || !retryable(outcome) {
					return resp, err
				}
				wait := r.Backoff(n)
				if err == nil {
					if after, ok := retryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
						wait = after
					}
				}
				if deadline, ok := ctx.Deadline(); wait > maxDelay || ok && time.Until(deadline) < wait {
					return resp, err
				}
				body, bodyErr := rewind(req)
				if bodyErr != nil {
					return resp, err
				}
				if r.OnRetry != nil {
					r.OnRetry(n, outcome, wait)
				}
				if resp != nil {
					discard(resp.Body)
				}
				if !sleepCtx(ctx, wait) {
					if body != nil {
						body.Close()
					}
					return nil, &retryInterrupted{ctx: ctx, last: outcome, attempts: n}
				}
				clone := *req
				clone.Body = body
				attempt = &clone
			}
		})
	}
}

// transientHTTP is the default classification of Retry.
func transientHTTP(err error) bool {
	if status, ok := err.(statusError); ok {
		switch int(status) {
		case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		}
		return false
	}
	return true
}

// replayable reports whether req may be sent again.
func replayable(req *http.Request) bool {
	if req.Body != nil && req.Body != http.NoBody && req.GetBody == nil {
		return false
	}
	switch req.Method {
	case "", http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodTrace, http.MethodPut, http.MethodDelete:
		return true
	}
	_, key := req.Header["Idempotency-Key"]
	_, xKey := req.Header["X-Idempotency-Key"]
	return key || xKey
}

// rewind returns a fresh copy of req's body, or nil for a request without one.
func rewind(req *http.Request) (io.ReadCloser, error) {
	if req.Body == nil || req.Body == http.NoBody {
		return req.Body, nil
	}
	return req.GetBody()
}

// discard drains a little of body, so that its connection can be reused,
// and closes it.
func discard(body io.ReadCloser) {
	_, _ = io.CopyN(io.Discard, body, 64<<10)
	_ = body.Close()
}

// retryAfter parses a Retry-After value: delay seconds or an HTTP date.
func retryAfter(v string, now time.Time) (time.Duration, bool) {
	if v == "" {
		return 0, false
	}
	if seconds, err := strconv.ParseUint(v, 10, 32); err == nil {
		return time.Duration(seconds) * time.Second, true
	}
	if date, err := http.ParseTime(v); err == nil {
		return max(date.Sub(now), 0), true
	}
	return 0, false
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// retryInterrupted reports that the request's context ended while waiting
// for the next attempt. It matches the context's error and cause, and the
// last attempt's error.
type retryInterrupted struct {
	ctx      context.Context
	last     error
	attempts int
}

func (e *retryInterrupted) Error() string {
	return fmt.Sprintf("trans: %v after %d attempts: %v", context.Cause(e.ctx), e.attempts, e.last)
}

func (e *retryInterrupted) Unwrap() []error {
	return []error{e.ctx.Err(), context.Cause(e.ctx), e.last}
}

// Breaker stops sending requests to a host that keeps failing, with a
// resil.Breaker for each host and port of the request URL, so one failing
// dependency does not trip the others. By default a transport error and a
// response with a 5xx status count as failures; set cfg.IsFailure to choose
// otherwise. It receives the transport error, or for a response with a
// status of 400 or above an error whose HTTPStatus() int method returns
// that status; other responses are successes. A request whose caller
// cancelled it is not counted. A response counts once its headers arrive,
// before its body is read.
//
// While the circuit is open, requests fail at once with an error that
// matches resil.ErrOpen and whose HTTPStatus() is 503, so a handler that
// returns it answers 503. Up to 1024 hosts are remembered in insertion order; use one per set of dependencies. Breaker panics if cfg is
// invalid.
func Breaker(cfg resil.BreakerConfig) Middleware {
	return BreakerWithLimit(cfg, 1024)
}

// BreakerWithLimit is Breaker with a positive bound on retained hosts.
// Only idle closed circuits can be replaced. If none is available, the new
// host is served without retaining its circuit.
func BreakerWithLimit(cfg resil.BreakerConfig, limit int) Middleware {
	if limit <= 0 {
		panic("trans: invalid breaker host limit")
	}
	if cfg.IsFailure == nil {
		cfg.IsFailure = func(err error) bool {
			if status, ok := err.(statusError); ok {
				return status >= 500
			}
			return true
		}
	}
	if err := cfg.Validate(); err != nil {
		panic("trans: " + err.Error())
	}
	var mu sync.Mutex
	type circuit struct {
		*resil.Breaker
		active     int
		generation uint64
	}
	breakers := make(map[string]*circuit)
	hosts := make([]string, limit)
	cursor := 0
	lookup := func(host string) *circuit {
		mu.Lock()
		defer mu.Unlock()
		if c := breakers[host]; c != nil {
			c.active++
			c.generation++
			return c
		}
		b, _ := resil.NewBreaker(cfg)
		c := &circuit{Breaker: b, active: 1}
		slot := len(breakers)
		if slot == limit {
			for range limit {
				i := cursor
				cursor = (cursor + 1) % limit
				victim := hosts[i]
				old := breakers[victim]
				if old.active != 0 {
					continue
				}
				generation := old.generation
				// State may fire a user callback when the cooldown expires.
				closed := func() bool {
					mu.Unlock()
					defer mu.Lock()
					return old.State() == resil.Closed
				}()
				if existing := breakers[host]; existing != nil {
					existing.active++
					existing.generation++
					return existing
				}
				if closed && old == breakers[victim] && generation == old.generation {
					delete(breakers, victim)
					slot = i
					break
				}
			}
			if slot == limit {
				return c
			}
		}
		hosts[slot] = host
		breakers[host] = c
		return c
	}
	return func(next http.RoundTripper) http.RoundTripper {
		return roundTripFunc(func(req *http.Request) (*http.Response, error) {
			var resp *http.Response
			c := lookup(req.URL.Host)
			defer func() { mu.Lock(); c.active--; mu.Unlock() }()
			err := c.Do(req.Context(), func(context.Context) error {
				var err error
				resp, err = next.RoundTrip(req)
				if err != nil || resp.StatusCode < 400 {
					return err
				}
				return statusError(resp.StatusCode)
			})
			if _, ok := err.(statusError); ok || err == nil {
				return resp, nil
			}
			if errors.Is(err, resil.ErrOpen) && resp == nil {
				return nil, &circuitOpen{host: req.URL.Host}
			}
			return resp, err
		})
	}
}

// circuitOpen is the error of a request that an open breaker refused.
type circuitOpen struct{ host string }

func (e *circuitOpen) Error() string   { return "trans: circuit breaker is open for " + e.host }
func (e *circuitOpen) Unwrap() error   { return resil.ErrOpen }
func (e *circuitOpen) HTTPStatus() int { return http.StatusServiceUnavailable }
