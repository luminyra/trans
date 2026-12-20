package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans"
)

// script answers the round trips it receives with the given outcomes in turn,
// repeating the last one.
type script struct {
	calls    atomic.Int32
	outcomes []func(*http.Request) (*http.Response, error)
	bodies   []string
	closed   atomic.Int32
}

func (s *script) RoundTrip(r *http.Request) (*http.Response, error) {
	n := int(s.calls.Add(1)) - 1
	if r.Body != nil {
		body, _ := io.ReadAll(r.Body)
		s.bodies = append(s.bodies, string(body))
	}
	return s.outcomes[min(n, len(s.outcomes)-1)](r)
}

func (s *script) respond(status int, header ...string) func(*http.Request) (*http.Response, error) {
	return func(r *http.Request) (*http.Response, error) {
		h := http.Header{}
		for i := 0; i+1 < len(header); i += 2 {
			h.Set(header[i], header[i+1])
		}
		return &http.Response{StatusCode: status, Header: h, Request: r, Body: &trackedBody{Reader: strings.NewReader("body"), closed: &s.closed}}, nil
	}
}

func fail(err error) func(*http.Request) (*http.Response, error) {
	return func(*http.Request) (*http.Response, error) { return nil, err }
}

type trackedBody struct {
	io.Reader
	closed *atomic.Int32
}

func (b *trackedBody) Close() error { b.closed.Add(1); return nil }

var fast = resil.Retry{Delay: time.Microsecond, Attempts: 3}

func TestChainClient(t *testing.T) {
	var order []string
	tag := func(name string) Middleware {
		return func(next http.RoundTripper) http.RoundTripper {
			return roundTripFunc(func(r *http.Request) (*http.Response, error) {
				order = append(order, name)
				return next.RoundTrip(r)
			})
		}
	}
	s := &script{}
	s.outcomes = append(s.outcomes, s.respond(200))
	rt := Chain(s, tag("outer"), tag("inner"))
	if _, err := rt.RoundTrip(httptest.NewRequest("GET", "http://a.example/", nil)); err != nil {
		t.Fatal(err)
	}
	if strings.Join(order, ",") != "outer,inner" {
		t.Errorf("order %v", order)
	}
	if Chain(nil) != http.DefaultTransport {
		t.Error("nil transport is not http.DefaultTransport")
	}
}

func TestClientRetry(t *testing.T) {
	for _, tc := range []struct {
		name     string
		method   string
		body     string
		getBody  bool
		header   string
		outcomes func(*script) []func(*http.Request) (*http.Response, error)
		calls    int
		status   int
		wantErr  bool
	}{
		{"success", "GET", "", false, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){s.respond(200)}
		}, 1, 200, false},
		{"503 then success", "GET", "", false, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){s.respond(503), s.respond(200)}
		}, 2, 200, false},
		{"transport error then success", "DELETE", "", false, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){fail(errors.New("reset")), s.respond(204)}
		}, 2, 204, false},
		{"exhausted", "GET", "", false, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){s.respond(502)}
		}, 3, 502, false},
		{"exhausted with error", "GET", "", false, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){fail(errors.New("refused"))}
		}, 3, 0, true},
		{"500 is final", "GET", "", false, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){s.respond(500), s.respond(200)}
		}, 1, 500, false},
		{"404 is final", "GET", "", false, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){s.respond(404), s.respond(200)}
		}, 1, 404, false},
		{"POST is not retried", "POST", "x", true, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){s.respond(503), s.respond(200)}
		}, 1, 503, false},
		{"POST with idempotency key", "POST", "order", true, "Idempotency-Key", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){s.respond(503), s.respond(201)}
		}, 2, 201, false},
		{"PUT with replayable body", "PUT", "doc", true, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){s.respond(503), s.respond(200)}
		}, 2, 200, false},
		{"PUT with one-shot body", "PUT", "doc", false, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){s.respond(503), s.respond(200)}
		}, 1, 503, false},
		{"rejection is final", "GET", "", false, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){fail(&circuitOpen{"a.example"}), s.respond(200)}
		}, 1, 0, true},
		{"stop is final", "GET", "", false, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){fail(resil.Stop(errors.New("bad"))), s.respond(200)}
		}, 1, 0, true},
		{"Retry-After beyond the cap", "GET", "", false, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){s.respond(429, "Retry-After", "120"), s.respond(200)}
		}, 1, 429, false},
		{"Retry-After now", "GET", "", false, "", func(s *script) []func(*http.Request) (*http.Response, error) {
			return []func(*http.Request) (*http.Response, error){s.respond(429, "Retry-After", "0"), s.respond(200)}
		}, 2, 200, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &script{}
			s.outcomes = tc.outcomes(s)
			var body io.Reader
			if tc.body != "" {
				body = strings.NewReader(tc.body)
				if !tc.getBody {
					body = io.MultiReader(body) // hides the type http.NewRequest recognizes
				}
			}
			req, _ := http.NewRequestWithContext(t.Context(), tc.method, "http://a.example/", body)
			if tc.header != "" {
				req.Header.Set(tc.header, "k1")
			}
			r := fast
			r.MaxDelay = time.Minute
			resp, err := Retry(r)(s).RoundTrip(req)
			if int(s.calls.Load()) != tc.calls {
				t.Errorf("%d calls, want %d", s.calls.Load(), tc.calls)
			}
			if tc.wantErr != (err != nil) {
				t.Fatalf("error %v", err)
			}
			if err == nil {
				if resp.StatusCode != tc.status {
					t.Errorf("status %d, want %d", resp.StatusCode, tc.status)
				}
				if got := s.closed.Load(); int(got) != tc.calls-1 && !strings.HasPrefix(tc.name, "transport error") {
					t.Errorf("%d bodies closed, want %d", got, tc.calls-1)
				}
				if data, _ := io.ReadAll(resp.Body); string(data) != "body" {
					t.Errorf("last body %q", data)
				}
			}
			for i, b := range s.bodies {
				if b != tc.body {
					t.Errorf("attempt %d sent %q, want %q", i+1, b, tc.body)
				}
			}
		})
	}
}

func TestClientRetryOptions(t *testing.T) {
	t.Run("Retryable and OnRetry", func(t *testing.T) {
		s := &script{}
		s.outcomes = append(s.outcomes, s.respond(500), s.respond(200))
		var retried []error
		r := fast
		r.Retryable = func(err error) bool {
			e, ok := errors.AsType[interface {
				error
				HTTPStatus() int
			}](err)
			return ok && e.HTTPStatus() == 500
		}
		r.OnRetry = func(_ int, err error, _ time.Duration) { retried = append(retried, err) }
		resp, err := Retry(r)(s).RoundTrip(httptest.NewRequest("GET", "http://a.example/", nil))
		if err != nil || resp.StatusCode != 200 || len(retried) != 1 || retried[0].Error() != "HTTP 500 Internal Server Error" {
			t.Errorf("%v %v %v", resp, err, retried)
		}
	})
	t.Run("one attempt", func(t *testing.T) {
		s := &script{}
		s.outcomes = append(s.outcomes, s.respond(503))
		if resp, _ := Retry(resil.Retry{Attempts: 1})(s).RoundTrip(httptest.NewRequest("GET", "http://a.example/", nil)); resp.StatusCode != 503 || s.calls.Load() != 1 {
			t.Errorf("%d after %d calls", resp.StatusCode, s.calls.Load())
		}
	})
	t.Run("deadline too close", func(t *testing.T) {
		s := &script{}
		s.outcomes = append(s.outcomes, s.respond(503))
		ctx, cancel := context.WithTimeout(t.Context(), time.Hour)
		defer cancel()
		req := httptest.NewRequest("GET", "http://a.example/", nil).WithContext(ctx)
		resp, err := Retry(resil.Retry{Delay: 2 * time.Hour, MaxDelay: 3 * time.Hour})(s).RoundTrip(req)
		if err != nil || resp.StatusCode != 503 || s.calls.Load() != 1 {
			t.Errorf("%v %v after %d calls", resp, err, s.calls.Load())
		}
	})
	t.Run("canceled with the response", func(t *testing.T) {
		// The context ended with the response in hand: no wait, no error.
		s2 := &script{}
		ctx2, cancel2 := context.WithCancel(t.Context())
		s2.outcomes = append(s2.outcomes, func(r *http.Request) (*http.Response, error) {
			cancel2()
			return s2.respond(503)(r)
		})
		if resp, err := Retry(fast)(s2).RoundTrip(httptest.NewRequest("GET", "http://a.example/", nil).WithContext(ctx2)); err != nil || resp.StatusCode != 503 {
			t.Errorf("%v %v", resp, err)
		}
	})
	t.Run("interrupted backoff", func(t *testing.T) {
		s := &script{}
		s.outcomes = append(s.outcomes, s.respond(503))
		ctx, cancel := context.WithCancelCause(t.Context())
		cause := errors.New("shutting down")
		r := resil.Retry{Delay: time.Hour, OnRetry: func(int, error, time.Duration) { go cancel(cause) }}
		req, _ := http.NewRequestWithContext(ctx, "PUT", "http://a.example/", strings.NewReader("x"))
		_, err := Retry(r)(s).RoundTrip(req)
		if !errors.Is(err, context.Canceled) || !errors.Is(err, cause) || !strings.Contains(err.Error(), "after 1 attempts: HTTP 503") {
			t.Errorf("error %v", err)
		}
		if s.closed.Load() != 1 {
			t.Errorf("%d bodies closed", s.closed.Load())
		}
	})
	t.Run("GetBody fails", func(t *testing.T) {
		s := &script{}
		s.outcomes = append(s.outcomes, s.respond(503), s.respond(200))
		req, _ := http.NewRequest("PUT", "http://a.example/", strings.NewReader("x"))
		req.GetBody = func() (io.ReadCloser, error) { return nil, errors.New("gone") }
		resp, err := Retry(fast)(s).RoundTrip(req)
		if err != nil || resp.StatusCode != 503 || s.calls.Load() != 1 {
			t.Errorf("%v %v after %d calls", resp, err, s.calls.Load())
		}
	})
	t.Run("invalid", func(t *testing.T) {
		defer func() {
			if p := recover(); p == nil || !strings.HasPrefix(p.(string), "trans: ") {
				t.Errorf("panic %v", p)
			}
		}()
		Retry(resil.Retry{Attempts: -1})
	})
}

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	for v, want := range map[string]time.Duration{
		"3":                             3 * time.Second,
		"0":                             0,
		"Mon, 14 Dec 2026 12:00:10 GMT": 10 * time.Second,
		"Mon, 14 Dec 2026 11:00:00 GMT": 0,
	} {
		if got, ok := retryAfter(v, now); !ok || got != want {
			t.Errorf("%q: %v %v, want %v", v, got, ok, want)
		}
	}
	for _, v := range []string{"", "-1", "soon", "1.5"} {
		if _, ok := retryAfter(v, now); ok {
			t.Errorf("%q parsed", v)
		}
	}
}

func TestClientRetryHonoursRetryAfter(t *testing.T) {
	s := &script{}
	s.outcomes = append(s.outcomes, s.respond(503, "Retry-After", "1"), s.respond(200))
	var waits []time.Duration
	r := resil.Retry{Delay: time.Microsecond, OnRetry: func(_ int, _ error, wait time.Duration) { waits = append(waits, wait) }}
	start := time.Now()
	resp, err := Retry(r)(s).RoundTrip(httptest.NewRequest("GET", "http://a.example/", nil))
	if err != nil || resp.StatusCode != 200 || len(waits) != 1 || waits[0] != time.Second || time.Since(start) < time.Second {
		t.Errorf("%v %v waits %v", resp, err, waits)
	}
}

func TestClientTimeout(t *testing.T) {
	t.Run("in time", func(t *testing.T) {
		s := &script{}
		var deadline time.Time
		s.outcomes = append(s.outcomes, func(r *http.Request) (*http.Response, error) {
			deadline, _ = r.Context().Deadline()
			return s.respond(200)(r)
		})
		resp, err := Timeout(0)(s).RoundTrip(httptest.NewRequest("GET", "http://a.example/", nil))
		if err != nil {
			t.Fatal(err)
		}
		if d := time.Until(deadline); d < 4*time.Second || d > 5*time.Second {
			t.Errorf("deadline in %v, want 5s", d)
		}
		if data, err := io.ReadAll(resp.Body); err != nil || string(data) != "body" {
			t.Errorf("body %q %v", data, err)
		}
		if err := resp.Body.Close(); err != nil || s.closed.Load() != 1 {
			t.Errorf("close %v", err)
		}
	})
	t.Run("expired round trip", func(t *testing.T) {
		s := &script{outcomes: []func(*http.Request) (*http.Response, error){func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}}}
		_, err := Timeout(time.Millisecond)(s).RoundTrip(httptest.NewRequest("GET", "http://a.example/", nil))
		if !errors.Is(err, resil.ErrTimeout) || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "timed out after 1ms") {
			t.Errorf("error %v", err)
		}
	})
	t.Run("caller canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		s := &script{outcomes: []func(*http.Request) (*http.Response, error){func(r *http.Request) (*http.Response, error) {
			cancel()
			return nil, r.Context().Err()
		}}}
		_, err := Timeout(time.Hour)(s).RoundTrip(httptest.NewRequest("GET", "http://a.example/", nil).WithContext(ctx))
		if !errors.Is(err, context.Canceled) || errors.Is(err, resil.ErrTimeout) {
			t.Errorf("error %v", err)
		}
	})
	t.Run("slow body", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte("start"))
			http.NewResponseController(w).Flush()
			<-r.Context().Done()
		}))
		defer srv.Close()
		client := &http.Client{Transport: Chain(srv.Client().Transport, Timeout(50*time.Millisecond))}
		resp, err := client.Get(srv.URL)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if _, err := io.ReadAll(resp.Body); !errors.Is(err, resil.ErrTimeout) {
			t.Errorf("body error %v", err)
		}
	})
}

func TestClientBreaker(t *testing.T) {
	s := &script{}
	s.outcomes = append(s.outcomes, func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/error":
			return nil, errors.New("refused")
		case "/404":
			return s.respond(404)(r)
		case "/ok":
			return s.respond(200)(r)
		}
		return s.respond(503)(r)
	})
	var states []string
	rt := Breaker(resil.BreakerConfig{Failures: 2, Cooldown: time.Hour, OnStateChange: func(_, to resil.State) { states = append(states, to.String()) }})(s)
	get := func(url string) (*http.Response, error) {
		return rt.RoundTrip(httptest.NewRequest("GET", url, nil))
	}
	if resp, err := get("http://a.example/404"); err != nil || resp.StatusCode != 404 {
		t.Fatalf("%v %v", resp, err)
	}
	if resp, err := get("http://a.example/fail"); err != nil || resp.StatusCode != 503 {
		t.Fatalf("5xx: %v %v", resp, err)
	}
	if _, err := get("http://a.example/error"); err == nil || err.Error() != "refused" {
		t.Fatalf("transport error %v", err)
	}
	_, err := get("http://a.example/ok")
	if !errors.Is(err, resil.ErrOpen) || !errors.Is(err, resil.ErrRejected) {
		t.Fatalf("open circuit: %v", err)
	}
	if p := trans.Public(err); p.Status != 503 || err.Error() != "trans: circuit breaker is open for a.example" {
		t.Errorf("problem %+v, error %v", p, err)
	}
	if resp, err := get("http://b.example/ok"); err != nil || resp.StatusCode != 200 {
		t.Errorf("other host: %v %v", resp, err)
	}
	if strings.Join(states, ",") != "open" {
		t.Errorf("states %v", states)
	}

	custom := Breaker(resil.BreakerConfig{Failures: 1, IsFailure: func(err error) bool {
		e, ok := errors.AsType[interface {
			error
			HTTPStatus() int
		}](err)
		return ok && e.HTTPStatus() == 404
	}})(s)
	_, _ = custom.RoundTrip(httptest.NewRequest("GET", "http://a.example/fail", nil))
	_, _ = custom.RoundTrip(httptest.NewRequest("GET", "http://a.example/404", nil))
	if _, err := custom.RoundTrip(httptest.NewRequest("GET", "http://a.example/ok", nil)); !errors.Is(err, resil.ErrOpen) {
		t.Errorf("custom failure: %v", err)
	}

	defer func() {
		if p := recover(); p == nil {
			t.Error("no panic")
		}
	}()
	Breaker(resil.BreakerConfig{Failures: -1})
}

func TestBreakerRetainsOpenHosts(t *testing.T) {
	rt := Breaker(resil.BreakerConfig{Failures: 1, Cooldown: time.Hour})(roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, io.ErrUnexpectedEOF }))
	for i := 0; i <= 1024; i++ {
		_, _ = rt.RoundTrip(httptest.NewRequest("GET", "http://h"+strconv.Itoa(i), nil))
	}
	if _, err := rt.RoundTrip(httptest.NewRequest("GET", "http://h0", nil)); !errors.Is(err, resil.ErrOpen) {
		t.Fatalf("lost open host: %v", err)
	}
}

func TestBreakerLimitedHosts(t *testing.T) {
	rt := BreakerWithLimit(resil.BreakerConfig{Failures: 2, Cooldown: time.Hour}, 2)(roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, io.ErrUnexpectedEOF }))
	for _, host := range []string{"a", "a", "b", "c", "b"} {
		if _, err := rt.RoundTrip(httptest.NewRequest("GET", "http://"+host, nil)); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Fatal(host, err)
		}
	}
	if _, err := rt.RoundTrip(httptest.NewRequest("GET", "http://a", nil)); !errors.Is(err, resil.ErrOpen) {
		t.Fatal(err)
	}
}

func TestTimeoutSwitchingProtocols(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			conn, rw, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: echo\r\n\r\n")
			_ = rw.Flush()
			line, _ := rw.ReadString('\n')
			_, _ = rw.WriteString(line)
			_ = rw.Flush()
		}))
		c := srv.Client()
		c.Transport = Timeout(time.Second)(c.Transport)
		req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL, nil)
		req.Header.Set("Connection", "Upgrade")
		req.Header.Set("Upgrade", "echo")
		resp, err := c.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		conn, ok := resp.Body.(io.ReadWriteCloser)
		if resp.StatusCode != http.StatusSwitchingProtocols || !ok {
			t.Fatalf("status %d, writable body %v", resp.StatusCode, ok)
		}
		time.Sleep(2 * time.Second) // The upgraded connection outlives d.
		if _, err := io.WriteString(conn, "ping\n"); err != nil {
			t.Fatal(err)
		}
		got := make([]byte, 5)
		if _, err := io.ReadFull(conn, got); err != nil || string(got) != "ping\n" {
			t.Fatalf("echo %q, %v", got, err)
		}
	})
}
