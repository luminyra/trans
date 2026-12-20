package trans

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/resil"
)

func mustLimiter(t testing.TB, cfg resil.LimiterConfig) *resil.Limiter {
	t.Helper()
	l, err := resil.NewLimiter(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func serve(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

var ok = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })

func TestLimit(t *testing.T) {
	h := Limit(mustLimiter(t, resil.LimiterConfig{Rate: 1, Per: time.Hour, Burst: 2}))(ok)
	for i, want := range []int{204, 204, 429} {
		w := serve(h, httptest.NewRequest("GET", "/", nil))
		if w.Code != want {
			t.Fatalf("request %d: status %d, want %d", i, w.Code, want)
		}
		if want == 429 && (w.Header().Get("Content-Type") != "application/problem+json" || !strings.Contains(w.Body.String(), `"code":"RESOURCE_EXHAUSTED"`)) {
			t.Errorf("rejection: %v %s", w.Header(), w.Body)
		}
	}
}

func TestLimitClientGone(t *testing.T) {
	h := Limit(mustLimiter(t, resil.LimiterConfig{Rate: 1, Per: time.Hour, MaxWait: time.Hour}))(ok)
	serve(h, httptest.NewRequest("GET", "/", nil))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if w := serve(h, httptest.NewRequest("GET", "/", nil).WithContext(ctx)); w.Code != 499 {
		t.Errorf("status %d, want 499", w.Code)
	}
}

func TestLimitKeyed(t *testing.T) {
	l, err := resil.NewKeyedLimiter(resil.LimiterConfig{Rate: 1, Per: time.Hour}, 10)
	if err != nil {
		t.Fatal(err)
	}
	h := LimitKeyed(l, nil)(ok)
	request := func(addr string) int {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = addr
		return serve(h, r).Code
	}
	for _, tc := range []struct {
		addr string
		want int
	}{
		{"192.0.2.1:1000", 204},
		{"192.0.2.1:2000", 429}, // same client, another port
		{"192.0.2.2:1000", 204},
		{"[2001:db8::1]:443", 204},
		{"[2001:db8::1]:444", 429},
	} {
		if got := request(tc.addr); got != tc.want {
			t.Errorf("%s: status %d, want %d", tc.addr, got, tc.want)
		}
	}

	exempt := LimitKeyed(l, func(r *http.Request) string { return r.Header.Get("X-Key") })(ok)
	for range 3 {
		if w := serve(exempt, httptest.NewRequest("GET", "/", nil)); w.Code != 204 {
			t.Fatalf("empty key: status %d", w.Code)
		}
	}
}

func TestRemoteIP(t *testing.T) {
	for addr, want := range map[string]string{
		"192.0.2.1:80":   "192.0.2.1",
		"[::1]:80":       "::1",
		"198.51.100.1:0": "198.51.100.1",
		"@":              "@",
		"":               "",
	} {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = addr
		if got := RemoteIP(r); got != want {
			t.Errorf("RemoteIP(%q) = %q, want %q", addr, got, want)
		}
	}
}

func TestBulkhead(t *testing.T) {
	b, err := resil.NewBulkhead(resil.BulkheadConfig{MaxConcurrent: 1})
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	h := Bulkhead(b)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			close(entered)
			<-release
		}
		w.WriteHeader(204)
	}))
	var wg sync.WaitGroup
	wg.Go(func() { serve(h, httptest.NewRequest("GET", "/slow", nil)) })
	<-entered
	w := serve(h, httptest.NewRequest("GET", "/", nil))
	if w.Code != 503 || !strings.Contains(w.Body.String(), `"code":"UNAVAILABLE"`) {
		t.Errorf("while full: %d %s", w.Code, w.Body)
	}
	close(release)
	wg.Wait()
	if w := serve(h, httptest.NewRequest("GET", "/", nil)); w.Code != 204 {
		t.Errorf("after release: %d", w.Code)
	}
}

func TestTimeout(t *testing.T) {
	t.Run("nonpositive", func(t *testing.T) {
		if h := Timeout(0)(ok); h == nil {
			t.Fatal("nil handler")
		}
		var deadline bool
		Timeout(-1)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			_, deadline = r.Context().Deadline()
		})).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
		if deadline {
			t.Error("deadline set")
		}
	})
	t.Run("in time", func(t *testing.T) {
		var deadline time.Time
		w := serve(Timeout(time.Minute)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			deadline, _ = r.Context().Deadline()
			w.WriteHeader(204)
		})), httptest.NewRequest("GET", "/", nil))
		if w.Code != 204 || time.Until(deadline) < 50*time.Second {
			t.Errorf("status %d, deadline %v", w.Code, deadline)
		}
		if w.Header().Get("Connection") != "" {
			t.Errorf("Connection: %q", w.Header().Get("Connection"))
		}
	})
	t.Run("silent handler after deadline", func(t *testing.T) {
		w := serve(Timeout(time.Millisecond)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		})), httptest.NewRequest("GET", "/", nil))
		if w.Code != 504 || w.Header().Get("Connection") != "close" || !strings.Contains(w.Body.String(), "DEADLINE_EXCEEDED") {
			t.Errorf("%d %v %s", w.Code, w.Header(), w.Body)
		}
	})
	t.Run("started response", func(t *testing.T) {
		w := serve(Timeout(time.Millisecond)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(202)
			<-r.Context().Done()
		})), httptest.NewRequest("GET", "/", nil))
		if w.Code != 202 {
			t.Errorf("status %d", w.Code)
		}
	})
	t.Run("client gone", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		w := serve(Timeout(time.Minute)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			cancel()
			<-r.Context().Done()
		})), httptest.NewRequest("GET", "/", nil).WithContext(ctx))
		if w.Code != 200 || w.Body.Len() != 0 {
			t.Errorf("wrote %d %s for a client that left", w.Code, w.Body)
		}
	})
	t.Run("pattern", func(t *testing.T) {
		mux := http.NewServeMux()
		mux.Handle("GET /orders/{id}", ok)
		r := httptest.NewRequest("GET", "/orders/7", nil)
		serve(Timeout(time.Minute)(mux), r)
		if r.Pattern != "GET /orders/{id}" {
			t.Errorf("outer pattern %q", r.Pattern)
		}
	})
	t.Run("stalled upload", func(t *testing.T) {
		readErr := make(chan error, 1)
		srv := httptest.NewServer(Timeout(50 * time.Millisecond)(HandlerFunc(func(_ http.ResponseWriter, r *http.Request) error {
			_, err := io.ReadAll(r.Body)
			readErr <- err
			return err
		})))
		defer srv.Close()
		body, upload := io.Pipe()
		defer upload.Close()
		go func() { _, _ = upload.Write([]byte("partial")) }()
		req, _ := http.NewRequestWithContext(t.Context(), "POST", srv.URL, body)
		req.ContentLength = 100
		resp, err := srv.Client().Do(req)
		if err == nil {
			resp.Body.Close()
		}
		select {
		case err := <-readErr:
			if err == nil {
				t.Error("body read succeeded")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("body read still blocked")
		}
	})
}

func TestRejectRequestKeepsContextError(t *testing.T) {
	w := httptest.NewRecorder()
	rejectRequest(w, httptest.NewRequest("GET", "/", nil), context.DeadlineExceeded, 429)
	if w.Code != 504 {
		t.Errorf("status %d", w.Code)
	}
	w = httptest.NewRecorder()
	rejectRequest(w, httptest.NewRequest("GET", "/", nil), errors.Join(resil.ErrFull), 503)
	if w.Code != 503 {
		t.Errorf("status %d", w.Code)
	}
}
