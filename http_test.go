package trans

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/errs"
)

func TestHandlerFunc(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(logger) })
	for _, tc := range []struct {
		name string
		act  func(http.ResponseWriter)
		want int
	}{
		{"before write", func(http.ResponseWriter) {}, 500},
		{"after header", func(w http.ResponseWriter) { w.WriteHeader(204) }, 204},
		{"after body", func(w http.ResponseWriter) { _, _ = w.Write([]byte("ok")) }, 200},
		{"after flush", func(w http.ResponseWriter) { _ = http.NewResponseController(w).Flush() }, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			HandlerFunc(func(w http.ResponseWriter, _ *http.Request) error {
				tc.act(w)
				return errors.New("private error")
			}).ServeHTTP(w, httptest.NewRequest("POST", "/hooks", nil))
			if w.Code != tc.want || strings.Contains(w.Body.String(), "private") ||
				(w.Header().Get("Content-Type") == "application/problem+json") != (tc.want == 500) {
				t.Fatalf("%d %v %q", w.Code, w.Header(), w.Body)
			}
		})
	}
	if strings.Count(logs.String(), "http handler error") != 3 {
		t.Fatalf("logs = %s", &logs)
	}
}

type controlWriter struct {
	*httptest.ResponseRecorder
	conn     net.Conn
	deadline time.Time
}

func (w *controlWriter) SetWriteDeadline(t time.Time) error {
	w.deadline = t
	return nil
}

func (w *controlWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return w.conn, bufio.NewReadWriter(bufio.NewReader(w.conn), bufio.NewWriter(w.conn)), nil
}

func TestHandlerResponseController(t *testing.T) {
	left, right := net.Pipe()
	t.Cleanup(func() { _ = left.Close(); _ = right.Close() })
	w := &controlWriter{ResponseRecorder: httptest.NewRecorder(), conn: left}
	deadline := time.Now().Add(time.Second)
	HandlerFunc(func(wrapped http.ResponseWriter, _ *http.Request) error {
		controller := http.NewResponseController(wrapped)
		if err := controller.SetWriteDeadline(deadline); err != nil || !w.deadline.Equal(deadline) {
			t.Fatalf("SetWriteDeadline: %v, %s", err, w.deadline)
		}
		conn, rw, err := controller.Hijack()
		if err != nil || conn != left || rw == nil {
			t.Fatalf("Hijack: %v, %v, %v", conn, rw, err)
		}
		return nil
	}).ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
}

func TestReadJSON(t *testing.T) {
	const limit = 4 << 20
	for _, tc := range []struct {
		name, media, body string
		status            int
	}{
		{"parameters", "application/json; charset=utf-8", `{"name":"order"}`, 0},
		{"suffix", "application/vnd.example+json", `{"name":"order"}`, 0},
		{"exact limit", "application/json", `{"name":"order"}` + strings.Repeat(" ", limit-len(`{"name":"order"}`)), 0},
		{"wrong media", "text/plain", "{}", 415},
		{"no media", "", "{}", 415},
		{"missing subtype", "+json", "{}", 415},
		{"oversized", "application/json", strings.Repeat(" ", limit+1), 413},
		{"unknown member", "application/json", `{"name":"order","addedLater":true}`, 0},
		{"trailing value", "application/json", "{} {}", 400},
		{"malformed", "application/json", "{", 400},
		{"empty", "application/json", "", 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/", strings.NewReader(tc.body))
			r.Header.Set("Content-Type", tc.media)
			var dst struct {
				Name string `json:"name"`
			}
			err := ReadJSON(r, &dst)
			if tc.status == 0 {
				if err != nil || dst.Name != "order" {
					t.Fatalf("Decode = %+v, %v", dst, err)
				}
				return
			}
			p := Public(err)
			if p == nil || p.Status != tc.status ||
				tc.status == 400 && (p.Code != InvalidArgument || p.Message != "request body is not valid JSON") {
				t.Fatalf("Decode problem = %+v", p)
			}
		})
	}
}

func TestWriteJSON(t *testing.T) {
	w := httptest.NewRecorder()
	if err := WriteJSON(w, http.StatusCreated, func() {}); err == nil || w.Body.Len() != 0 || len(w.Header()) != 0 {
		t.Fatalf("encoding failure = %v, headers %v", err, w.Header())
	}
	if err := WriteJSON(w, http.StatusCreated, map[string]string{"name": "order"}); err != nil || w.Code != http.StatusCreated ||
		w.Header().Get("Content-Type") != "application/json" || w.Header().Get("X-Content-Type-Options") != "nosniff" ||
		w.Body.String() != `{"name":"order"}` {
		t.Fatalf("%d %v %q, %v", w.Code, w.Header(), w.Body, err)
	}
}

func TestRecoverAndChain(t *testing.T) {
	var logs, trace bytes.Buffer
	traceAction := func(name string) Middleware {
		return func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				trace.WriteString(name + " ")
				defer trace.WriteString(name + " ")
				next.ServeHTTP(w, r)
			})
		}
	}
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	r := httptest.NewRequest("GET", "/hook", nil)
	w := httptest.NewRecorder()
	Chain(HandlerFunc(func(http.ResponseWriter, *http.Request) error { panic("failed") }),
		traceAction("outer"), Recover(logger), traceAction("inner")).ServeHTTP(w, r)
	if w.Code != 500 || trace.String() != "outer inner inner outer " ||
		!strings.Contains(logs.String(), "http handler panic") ||
		!strings.Contains(logs.String(), "stacktrace") || strings.Contains(w.Body.String(), "failed") {
		t.Fatalf("%d %q, trace %q, logs %q", w.Code, w.Body, &trace, &logs)
	}
	quiet := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	t.Cleanup(func() { slog.SetDefault(quiet) })
	w = httptest.NewRecorder()
	Recover(nil)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "started")
		panic("failed")
	})).ServeHTTP(w, r)
	if w.Code != 200 || w.Body.String() != "started" {
		t.Fatalf("committed response changed: %d %q", w.Code, w.Body)
	}
	p := errs.Recover(func() {
		Recover(logger)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			panic(http.ErrAbortHandler)
		})).ServeHTTP(w, r)
	})
	if errors.Unwrap(p) != http.ErrAbortHandler {
		t.Fatalf("abort panic = %v", p)
	}
}
