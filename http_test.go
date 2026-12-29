package trans

import (
	"bufio"
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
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

func TestPathPrefix(t *testing.T) {
	var builds int
	cors := CORS(CORSConfig{AllowedOrigins: []string{"https://console.example"}})
	h := Chain(http.NotFoundHandler(), PathPrefix("/v1/admin/", func(next http.Handler) http.Handler {
		builds++
		return cors(next)
	}))
	for _, tc := range []struct {
		path, origin string
		status       int
	}{
		{"/v1/admin", "https://console.example", 404},
		{"/v1/adminx/", "https://console.example", 404},
		{"/public?path=/v1/admin/", "https://console.example", 404},
		{"/v1/admin/", "https://console.example", 204},
		{"/v1/admin/apps", "https://other.example", 403},
	} {
		r := httptest.NewRequest(http.MethodOptions, tc.path, nil)
		r.Header.Set("Origin", tc.origin)
		r.Header.Set("Access-Control-Request-Method", "GET")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Errorf("%s: got %d, want %d", tc.path, w.Code, tc.status)
		}
	}
	if builds != 1 {
		t.Errorf("middleware built %d times", builds)
	}
}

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
	if strings.Count(logs.String(), "http handler error") != 4 || strings.Count(logs.String(), `"status":500`) != 1 {
		t.Fatalf("logs = %s", &logs)
	}
	// A 4xx error is the client's; only 5xx errors are logged.
	logs.Reset()
	for _, err := range []error{errs.New("no row", Status(NotFound)), errs.New("db down", Status(Unavailable))} {
		HandlerFunc(func(http.ResponseWriter, *http.Request) error { return err }).
			ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
	}
	if !strings.Contains(logs.String(), "db down") || strings.Contains(logs.String(), "no row") || !strings.Contains(logs.String(), `"status":503`) {
		t.Fatalf("logs = %s", &logs)
	}
	// With debug logging, 4xx errors are recorded too.
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	logs.Reset()
	HandlerFunc(func(http.ResponseWriter, *http.Request) error { return errs.New("no row", Status(NotFound)) }).
		ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/", nil))
	if !strings.Contains(logs.String(), `"level":"DEBUG"`) || !strings.Contains(logs.String(), `"status":404`) {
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
	committed := errs.Recover(func() {
		Recover(nil)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, "started")
			panic("failed")
		})).ServeHTTP(w, r)
	})
	if committed == nil || errors.Unwrap(committed) != http.ErrAbortHandler {
		t.Error("partial response was not aborted")
	}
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

type unreadable struct{}

func (unreadable) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

type celsius float64

func (c *celsius) UnmarshalText(b []byte) error { return errors.New("bad temperature") }

func TestReadJSONErrors(t *testing.T) {
	type item struct {
		SKU string `json:"sku"`
		Qty int8   `json:"qty"`
	}
	type order struct {
		Amount  int             `json:"amount"`
		Paid    bool            `json:"paid"`
		Items   []item          `json:"items"`
		Tags    map[string]bool `json:"tags"`
		Data    []byte          `json:"data"`
		Temp    celsius         `json:"temp"`
		Created time.Time       `json:"created"`
	}
	for _, tc := range []struct {
		name, body, message, reason string
		cause                       bool
	}{
		{"string for number", `{"amount":"12"}`, "amount must be a number", "INVALID_TYPE", true},
		{"number for bool", `{"paid":1}`, "paid must be true or false", "INVALID_TYPE", true},
		{"nested element", `{"items":[{"sku":"a"},{"qty":"2"}]}`, "items[1].qty must be a number", "INVALID_TYPE", true},
		{"out of range", `{"items":[{"qty":300}]}`, "items[0].qty has an invalid value", "INVALID_VALUE", true},
		{"object for array", `{"items":{}}`, "items must be an array", "INVALID_TYPE", true},
		{"map value", `{"tags":{"a":"yes"}}`, "tags.a must be true or false", "INVALID_TYPE", true},
		{"bytes", `{"data":[1]}`, "data must be a string", "INVALID_TYPE", true},
		{"text unmarshaler", `{"temp":"hot"}`, "temp has an invalid value", "INVALID_VALUE", true},
		{"array root", `[1]`, "request body must be an object", "INVALID_TYPE", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/", strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")
			var dst order
			err := ReadJSON(r, &dst)
			p := Public(err)
			if p == nil || p.Status != 400 || p.Message != tc.message || len(p.Details) != 1 ||
				!strings.Contains(string(p.Details[0]), `"reason":"`+tc.reason+`"`) {
				t.Fatalf("Public = %+v (%v)", p, err)
			}
			if _, ok := errors.AsType[*json.SemanticError](err); ok != tc.cause {
				t.Fatalf("cause lost: %v", err)
			}
			if strings.Contains(p.Message, "int") || strings.Contains(string(p.Details[0]), "trans.") {
				t.Fatalf("Go type leaked: %+v", p)
			}
		})
	}

	r := httptest.NewRequest("POST", "/", strings.NewReader(`{"amount":`))
	r.Header.Set("Content-Type", "application/json")
	err := ReadJSON(r, &struct{}{})
	if _, ok := errors.AsType[*jsontext.SyntacticError](err); !ok || Public(err).Message != "request body is not valid JSON" {
		t.Fatalf("syntax error = %v", err)
	}
	r = httptest.NewRequest("POST", "/", unreadable{})
	r.Header.Set("Content-Type", "application/json")
	err = ReadJSON(r, &struct{}{})
	if p := Public(err); p.Status != 400 || p.Message != "request body could not be read" || !strings.Contains(err.Error(), "connection reset") {
		t.Fatalf("read error = %v, %+v", err, p)
	}
}

type plainWriter struct {
	header http.Header
	body   bytes.Buffer
}

func (w *plainWriter) Header() http.Header         { return w.header }
func (w *plainWriter) Write(b []byte) (int, error) { return w.body.Write(b) }
func (w *plainWriter) WriteHeader(int)             {}

type readerFromWriter struct {
	*httptest.ResponseRecorder
	read bool
}

func (w *readerFromWriter) ReadFrom(r io.Reader) (int64, error) {
	w.read = true
	return io.Copy(w.ResponseRecorder, r)
}

func TestHandlerWriterInterfaces(t *testing.T) {
	recorder := httptest.NewRecorder()
	HandlerFunc(func(w http.ResponseWriter, _ *http.Request) error {
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("wrapper is not an http.Flusher")
		}
		flusher.Flush()
		return errors.New("after flush")
	}).ServeHTTP(recorder, httptest.NewRequest("GET", "/", nil))
	if !recorder.Flushed || recorder.Code != 200 {
		t.Fatalf("flush = %v, %d", recorder.Flushed, recorder.Code)
	}

	from := &readerFromWriter{ResponseRecorder: httptest.NewRecorder()}
	HandlerFunc(func(w http.ResponseWriter, _ *http.Request) error {
		if _, err := io.Copy(w, struct{ io.Reader }{strings.NewReader("file")}); err != nil {
			t.Fatal(err)
		}
		return errors.New("after copy")
	}).ServeHTTP(from, httptest.NewRequest("GET", "/", nil))
	if !from.read || from.Body.String() != "file" {
		t.Fatalf("ReadFrom = %v, %q", from.read, from.Body)
	}

	plain := &plainWriter{header: http.Header{}}
	HandlerFunc(func(w http.ResponseWriter, _ *http.Request) error {
		w.(http.Flusher).Flush() // not supported: the response has not started
		if _, err := io.Copy(w, struct{ io.Reader }{strings.NewReader("data")}); err != nil {
			t.Fatal(err)
		}
		return errors.New("after copy")
	}).ServeHTTP(plain, httptest.NewRequest("GET", "/", nil))
	if plain.body.String() != "data" {
		t.Fatalf("plain body = %q", &plain.body)
	}
	plain = &plainWriter{header: http.Header{}}
	HandlerFunc(func(w http.ResponseWriter, _ *http.Request) error {
		w.(http.Flusher).Flush()
		_, _ = io.Copy(w, struct{ io.Reader }{strings.NewReader("")})
		return errs.New("private", Status(NotFound))
	}).ServeHTTP(plain, httptest.NewRequest("GET", "/", nil))
	if !strings.Contains(plain.body.String(), "NOT_FOUND") {
		t.Fatalf("problem after empty copy = %q", &plain.body)
	}
}

func TestRecoverWrappedAbort(t *testing.T) {
	var logs bytes.Buffer
	w := httptest.NewRecorder()
	p := errs.Recover(func() {
		Recover(slog.New(slog.NewJSONHandler(&logs, nil)))(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			panic(fmt.Errorf("stream: %w", http.ErrAbortHandler))
		})).ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	})
	if errors.Unwrap(p) != http.ErrAbortHandler || logs.Len() != 0 || w.Body.Len() != 0 {
		t.Fatalf("panic %v, logs %q, body %q", p, &logs, w.Body)
	}
}
