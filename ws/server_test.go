package ws

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type openStream = func(context.Context) (Stream, error)
type testStream struct {
	send      func([]byte) error
	recv      func() ([]byte, error)
	closeSend func() error
}

func (s testStream) Send(p []byte) error   { return s.send(p) }
func (s testStream) Recv() ([]byte, error) { return s.recv() }
func (s testStream) CloseSend() error      { return s.closeSend() }

type wrappedWriter struct{ http.ResponseWriter }

func (w wrappedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func serve(t *testing.T, s *Server, open openStream) string {
	t.Helper()
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.Serve(wrappedWriter{w}, r, open, nil)
	}))
	t.Cleanup(h.Close)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*2)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	return "ws" + strings.TrimPrefix(h.URL, "http")
}

func connect(t *testing.T, address string, headers http.Header) *Conn {
	t.Helper()
	c, _, err := (&Dialer{Header: headers}).Dial(t.Context(), address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if err := c.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return c
}

func idle(ctx context.Context) (Stream, error) {
	return testStream{recv: waitForCancel(ctx)}, nil
}

func waitForCancel(ctx context.Context) func() ([]byte, error) {
	return func() ([]byte, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
}

func await(t *testing.T, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for stream")
	}
}

func readClose(t *testing.T, c *Conn, code int) {
	t.Helper()
	_, _, err := c.ReadMessage()
	close, ok := errors.AsType[*CloseError](err)
	if !ok || close.Code != code {
		t.Fatalf("read error %v, want close code %d", err, code)
	}
	if strings.Contains(close.Reason, "private") {
		t.Fatalf("private reason leaked: %s", close.Reason)
	}
}

func TestBidirectionalAndDisconnect(t *testing.T) {
	ended := make(chan struct{})
	s := &Server{ReadTimeout: 2 * time.Second}
	address := serve(t, s, func(ctx context.Context) (Stream, error) {
		context.AfterFunc(ctx, func() { close(ended) })
		events := make(chan []byte, 2)
		events <- []byte("welcome")
		return testStream{
			send: func(msg []byte) error {
				events <- msg
				return nil
			},
			recv: func() ([]byte, error) {
				select {
				case msg := <-events:
					return msg, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		}, nil
	})
	c := connect(t, address, nil)
	for _, msg := range []string{"welcome", "hello"} {
		if msg != "welcome" {
			if err := c.WriteMessage(Text, []byte(msg)); err != nil {
				t.Fatal(err)
			}
		}
		typ, data, err := c.ReadMessage()
		if err != nil || typ != Text || string(data) != msg {
			t.Fatalf("read = %d %q %v", typ, data, err)
		}
	}
	c.Close()
	await(t, ended)
}

func TestClientNormalClose(t *testing.T) {
	for _, code := range []int{CloseNormal, CloseGoingAway} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			opened := make(chan context.Context, 1)
			address := serve(t, new(Server), func(ctx context.Context) (Stream, error) {
				opened <- ctx
				return idle(ctx)
			})
			c := connect(t, address, nil)
			if err := c.WriteClose(code, ""); err != nil {
				t.Fatal(err)
			}
			readClose(t, c, code)
			ctx := <-opened
			await(t, ctx.Done())
			if ctx.Err() != context.Canceled || !errors.Is(context.Cause(ctx), context.Canceled) {
				t.Fatalf("upstream error = %v, cause = %v", ctx.Err(), context.Cause(ctx))
			}
		})
	}
}

func TestHalfClose(t *testing.T) {
	address := serve(t, new(Server), func(ctx context.Context) (Stream, error) {
		inputEnded := make(chan struct{})
		var request string
		replied := false
		return testStream{
			send: func(data []byte) error {
				request = string(data)
				return nil
			},
			closeSend: func() error {
				close(inputEnded)
				return nil
			},
			recv: func() ([]byte, error) {
				select {
				case <-inputEnded:
					if replied {
						return nil, io.EOF
					}
					replied = true
					return []byte("reply to " + request), nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		}, nil
	})
	c := connect(t, address, nil)
	for _, msg := range []string{"request", ""} {
		if err := c.WriteMessage(Text, []byte(msg)); err != nil {
			t.Fatal(err)
		}
	}
	kind, data, err := c.ReadMessage()
	if err != nil || kind != Text || string(data) != "reply to request" {
		t.Fatalf("reply = %d %q, %v", kind, data, err)
	}
	readClose(t, c, CloseNormal)
}

func TestDataAfterHalfClose(t *testing.T) {
	inputEnded := make(chan struct{})
	address := serve(t, new(Server), func(ctx context.Context) (Stream, error) {

		return testStream{
			recv: waitForCancel(ctx),
			send: func([]byte) error {
				t.Error("unexpected upstream data after half-close")
				return nil
			},
			closeSend: func() error {
				close(inputEnded)
				return nil
			},
		}, nil
	})
	c := connect(t, address, nil)
	if err := c.WriteMessage(Text, nil); err != nil {
		t.Fatal(err)
	}
	await(t, inputEnded)
	if err := c.WriteMessage(Text, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteMessage(Text, []byte("late")); err != nil {
		t.Fatal(err)
	}
	readClose(t, c, ClosePolicyViolation)
}

type invalidMessage struct{ code int }

func (e invalidMessage) Error() string           { return "private parser error" }
func (e invalidMessage) WebSocketCloseCode() int { return e.code }

func TestWireErrors(t *testing.T) {
	for _, tc := range []struct {
		name    string
		kind    MessageType
		data    []byte
		limit   int64
		code    int
		sendErr error
	}{
		{"binary", Binary, nil, 0, 1003, nil},
		{"UTF8", Text, []byte{0xfe}, 0, 1007, nil},
		{"bad proto", Text, []byte("?"), 0, 1007, fmt.Errorf("decode: %w", invalidMessage{1007})},
		{"invalid message", Text, []byte("?"), 0, 1007, fmt.Errorf("decode: %w", ErrInvalidMessage)},
		{"unsafe code", Text, []byte("?"), 0, 1011, invalidMessage{3999}},
		{"policy code", Text, []byte("?"), 0, 1008, invalidMessage{1008}},
		{"busy code", Text, []byte("?"), 0, 1013, invalidMessage{1013}},
		{"internal code", Text, []byte("?"), 0, 1011, invalidMessage{1011}},
		{"application code", Text, []byte("?"), 0, 4401, invalidMessage{4401}},
		{"reserved code", Text, []byte("?"), 0, 1011, invalidMessage{1005}},
		{"input too large", Text, []byte("abc"), 2, 1009, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Server{MaxMessageBytes: tc.limit}
			address := serve(t, s, func(ctx context.Context) (Stream, error) {

				return testStream{send: func([]byte) error { return tc.sendErr }, recv: waitForCancel(ctx)}, nil
			})
			c := connect(t, address, nil)
			if err := c.WriteMessage(tc.kind, tc.data); err != nil {
				t.Fatal(err)
			}
			readClose(t, c, tc.code)
		})
	}
}

func TestUpstreamEnd(t *testing.T) {
	for _, tc := range []struct {
		name             string
		openErr, recvErr error
		code             int
	}{
		{"open failure", errors.New("private gRPC status"), nil, 1011},
		{"end of stream", nil, io.EOF, 1000},
		{"large response", nil, nil, 1009},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := &Server{MaxMessageBytes: 4}
			address := serve(t, s, func(ctx context.Context) (Stream, error) {
				return testStream{recv: func() ([]byte, error) { return []byte("large"), tc.recvErr }}, tc.openErr
			})
			readClose(t, connect(t, address, nil), tc.code)
		})
	}
}

func TestOrigin(t *testing.T) {
	s := &Server{}
	address := serve(t, s, idle)
	_, resp, err := (&Dialer{Header: http.Header{"Origin": {"https://elsewhere.invalid"}}}).Dial(t.Context(), address)
	if err == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("handshake = %v %v", resp, err)
	}
	resp.Body.Close()
	c := connect(t, address, http.Header{"Origin": {"http" + strings.TrimPrefix(address, "ws")}})
	c.Close()
	s2 := &Server{CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == "https://approved.invalid" }}
	connect(t, serve(t, s2, idle), http.Header{"Origin": {"https://approved.invalid"}})
}

func TestRejectIsProblemJSON(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(*Server)
		want    int
		version string
		code    string
	}{
		{"drained", (*Server).Drain, 503, "", "UNAVAILABLE"},
		{"invalid handshake", nil, 400, "13", "INVALID_ARGUMENT"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var s Server
			if tc.prepare != nil {
				tc.prepare(&s)
			}
			w := httptest.NewRecorder()
			w.Header().Set("Content-Length", "1")
			s.Serve(w, httptest.NewRequest(http.MethodGet, "/socket", nil), nil, nil)
			res := w.Result()
			defer res.Body.Close()
			if res.StatusCode != tc.want || res.Header.Get("Content-Type") != "application/problem+json" ||
				res.Header.Get("X-Content-Type-Options") != "nosniff" || res.Header.Get("Content-Length") != "" ||
				res.Header.Get("Sec-WebSocket-Version") != tc.version {
				t.Fatalf("status %d, headers %v", res.StatusCode, res.Header)
			}
			var body map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || len(body) != 4 ||
				body["status"] != float64(tc.want) || body["title"] != http.StatusText(tc.want) ||
				body["detail"] != http.StatusText(tc.want) || body["code"] != tc.code {
				t.Fatalf("problem = %s, err = %v", w.Body, err)
			}

			// With onError, the caller writes the rejection.
			var custom Server
			if tc.prepare != nil {
				tc.prepare(&custom)
			}
			w = httptest.NewRecorder()
			var got error
			custom.Serve(w, httptest.NewRequest(http.MethodGet, "/socket", nil), nil, func(w http.ResponseWriter, _ *http.Request, err error) {
				got = err
				w.WriteHeader(http.StatusTeapot)
			})
			coded, ok := got.(interface{ HTTPStatus() int })
			if !ok || coded.HTTPStatus() != tc.want || got.Error() != http.StatusText(tc.want) ||
				w.Code != http.StatusTeapot || w.Header().Get("Sec-WebSocket-Version") != tc.version {
				t.Fatalf("onError got %v, response %d %v", got, w.Code, w.Header())
			}
		})
	}
}

func TestSameOrigin(t *testing.T) {
	for _, tc := range []struct {
		origin []string
		host   string
		tls    bool
		ok     bool
	}{
		{nil, "host", false, true},
		{[]string{"https://HOST"}, "host:443", true, true},
		{[]string{"https://host:443"}, "host", true, true},
		{[]string{"http://host"}, "host", true, true},
		{[]string{"https://host"}, "host", false, true},
		{[]string{"https://host"}, "host:80", false, false},
		{[]string{"https://host:8443"}, "host:8443", false, true},
		{[]string{"ws://host"}, "host", false, false},
		{[]string{"https://other"}, "host", false, false},
		{[]string{"http://host:88"}, "host", false, false},
		{[]string{"http://host/secret"}, "host", false, false},
		{[]string{"not a URL", "http://host"}, "host", false, false},
		{[]string{"null"}, "host", false, false},
	} {
		r := httptest.NewRequest("GET", "http://"+tc.host, nil)
		for _, v := range tc.origin {
			r.Header.Add("Origin", v)
		}
		if tc.tls {
			r.TLS = &tls.ConnectionState{}
		}
		if got := sameOrigin(r); got != tc.ok {
			t.Errorf("%v against %s = %t", tc.origin, tc.host, got)
		}
	}
}

func TestDrainAndShutdown(t *testing.T) {
	entered := make(chan struct{})
	s := &Server{}
	address := serve(t, s, func(ctx context.Context) (Stream, error) {
		close(entered)
		return idle(ctx)
	})
	c := connect(t, address, nil)
	await(t, entered)
	s.Drain()
	readClose(t, c, CloseGoingAway)
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, resp, err := new(Dialer).Dial(t.Context(), address)
	if err == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("after drain = %v %v", resp, err)
	}
	resp.Body.Close()
}

func TestForceShutdown(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	exited := make(chan struct{})
	s := &Server{WriteTimeout: time.Second}
	address := serve(t, s, func(ctx context.Context) (Stream, error) {
		close(entered)
		<-release
		close(exited)
		return nil, ctx.Err()
	})
	c := connect(t, address, nil)
	await(t, entered)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Shutdown = %v", err)
	}
	_, _, err := c.ReadMessage()
	if err == nil {
		t.Error("peer still connected")
	}
	close(release)
	await(t, exited)
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestBackpressure(t *testing.T) {
	entered := make(chan struct{})
	s := &Server{}
	address := serve(t, s, func(ctx context.Context) (Stream, error) {

		return testStream{
			send: func([]byte) error {
				close(entered)
				<-ctx.Done()
				return ctx.Err()
			},
			recv: waitForCancel(ctx),
		}, nil
	})
	c := connect(t, address, nil)
	if err := c.WriteMessage(Text, []byte("first")); err != nil {
		t.Fatal(err)
	}
	await(t, entered)
	for range 5 {
		if err := c.WriteMessage(Text, []byte("more")); err != nil {
			t.Fatal(err)
		}
	}
	readClose(t, c, CloseTryAgainLater)
}

func TestSendEOFStillDeliversFinalResponse(t *testing.T) {
	s := &Server{}
	started := make(chan struct{})
	address := serve(t, s, func(ctx context.Context) (Stream, error) {
		final := false
		return testStream{
			send: func([]byte) error {
				close(started)
				return io.EOF
			},
			recv: func() ([]byte, error) {
				select {
				case <-started:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				if final {
					return nil, io.EOF
				}
				final = true
				return []byte("last"), nil
			},
		}, nil
	})
	c := connect(t, address, nil)
	if err := c.WriteMessage(Text, []byte("request")); err != nil {
		t.Fatal(err)
	}
	if _, data, err := c.ReadMessage(); err != nil || string(data) != "last" {
		t.Fatalf("final response %q, %v", data, err)
	}
	readClose(t, c, CloseNormal)
}

func TestInvalidUpstreamText(t *testing.T) {
	address := serve(t, &Server{}, func(ctx context.Context) (Stream, error) {
		return testStream{recv: func() ([]byte, error) { return []byte{0xff}, nil }}, nil
	})
	readClose(t, connect(t, address, nil), CloseInternalError)
}

func TestUpgradeHeadersAndLog(t *testing.T) {
	var logs bytes.Buffer
	s := &Server{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}
	opened := make(chan struct{})
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Route", "selected")
		w.Header().Set("X-Backend", "test-service")
		w.Header().Add("Set-Cookie", "one=1")
		w.Header().Add("Set-Cookie", "two=2")
		w.Header().Set("Connection", "close, X-Internal-Hop")
		w.Header().Set("X-Internal-Hop", "private")
		w.Header().Set("Sec-WebSocket-Accept", "wrong")
		w.Header().Set("Sec-WebSocket-Extensions", "wrong")
		w.Header().Set("Upgrade", "wrong")
		w.Header().Set("Content-Length", "123")
		w.Header()["bad\r\nkey"] = []string{"value"}
		w.Header()["X-Invalid-Value"] = []string{"bad\r\nvalue"}
		s.Serve(wrappedWriter{w}, r, func(ctx context.Context) (Stream, error) {
			close(opened)
			return idle(ctx)
		}, nil)
	}))
	defer h.Close()
	c, resp, err := (&Dialer{Header: http.Header{"X-Route": {"untrusted"}}}).Dial(t.Context(), "ws"+strings.TrimPrefix(h.URL, "http")+"/session")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	await(t, opened)
	if resp.StatusCode != 101 || resp.Header.Get("X-Route") != "selected" || resp.Header.Get("X-Backend") != "test-service" || len(resp.Cookies()) != 2 {
		t.Fatalf("unexpected handshake %d %v", resp.StatusCode, resp.Header)
	}
	for _, name := range []string{"Sec-WebSocket-Accept", "Connection", "Upgrade"} {
		if len(resp.Header.Values(name)) != 1 {
			t.Fatalf("duplicate %s: %v", name, resp.Header.Values(name))
		}
	}
	for _, name := range []string{"Content-Length", "X-Internal-Hop", "X-Invalid-Value", "Sec-WebSocket-Extensions"} {
		if resp.Header.Get(name) != "" {
			t.Fatalf("unexpected handshake header %s", name)
		}
	}
	var record struct {
		Msg      string
		Request  map[string]string
		Response struct{ Status int }
	}
	if err := json.Unmarshal(logs.Bytes(), &record); err != nil {
		t.Fatal(err)
	}
	if record.Msg != "websocket upgrade" || len(record.Request) != 1 || record.Request["path"] != "/session" || record.Response.Status != 101 {
		t.Fatalf("unexpected upgrade log: %s", logs.Bytes())
	}
}

func TestPingKeepsIdleSessionOpen(t *testing.T) {
	s := &Server{PingInterval: 10 * time.Millisecond, ReadTimeout: 50 * time.Millisecond}
	c := connect(t, serve(t, s, idle), nil)
	pings := 0
	c.onPing = func([]byte) bool {
		pings++
		return true
	}
	// The client sends no messages, only pongs, for several read timeouts.
	if err := c.SetReadDeadline(time.Now().Add(200 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	_, _, err := c.ReadMessage()
	if timeout, ok := errors.AsType[net.Error](err); !ok || !timeout.Timeout() {
		t.Fatalf("read error %v, want the client's own timeout", err)
	}
	if pings < 3 {
		t.Fatalf("received %d pings, want at least 3", pings)
	}
}

func TestUnansweredPingsClose(t *testing.T) {
	s := &Server{PingInterval: 10 * time.Millisecond}
	c := connect(t, serve(t, s, idle), nil)
	c.onPing = func([]byte) bool { return false } // never answer
	readClose(t, c, CloseGoingAway)
}

func TestPingsDisabled(t *testing.T) {
	s := &Server{PingInterval: -1}
	c := connect(t, serve(t, s, idle), nil)
	c.onPing = func([]byte) bool {
		t.Error("ping sent with pings disabled")
		return false
	}
	if err := c.SetReadDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.ReadMessage(); err == nil {
		t.Fatal("unexpected message")
	}
}

func TestPingDefaults(t *testing.T) {
	for _, tc := range []struct {
		s          *Server
		ping, idle time.Duration
	}{
		{&Server{}, 30 * time.Second, time.Minute},
		{&Server{ReadTimeout: time.Second}, 30 * time.Second, time.Second},
		{&Server{PingInterval: -1}, 0, 0},
		{&Server{PingInterval: time.Second}, time.Second, 2 * time.Second},
	} {
		if ping, idle := tc.s.pingInterval(), tc.s.idleTimeout(); ping != tc.ping || idle != tc.idle {
			t.Errorf("PingInterval %v, ReadTimeout %v: ping %v idle %v, want %v %v",
				tc.s.PingInterval, tc.s.ReadTimeout, ping, idle, tc.ping, tc.idle)
		}
	}
}

func TestProblemCode(t *testing.T) {
	for status, want := range map[int]string{400: "INVALID_ARGUMENT", 403: "PERMISSION_DENIED", 405: "UNIMPLEMENTED", 426: "INVALID_ARGUMENT", 500: "INTERNAL", 503: "UNAVAILABLE"} {
		if got := problemCode(status); got != want {
			t.Errorf("problemCode(%d) = %s, want %s", status, got, want)
		}
	}
}

func TestProtocolErrorCloses1002(t *testing.T) {
	c := connect(t, serve(t, new(Server), idle), nil)
	// A text frame with the reserved RSV1 bit, masked as a client must.
	if _, err := c.conn.Write([]byte{0xc1, 0x80, 0, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
	readClose(t, c, CloseProtocolError)
	if got := protocolError("x").Error(); got != "websocket: protocol error: x" {
		t.Fatal(got)
	}
}

func TestClientCloseCodeEchoed(t *testing.T) {
	c := connect(t, serve(t, new(Server), idle), nil)
	if err := c.WriteClose(4001, "app reason"); err != nil {
		t.Fatal(err)
	}
	readClose(t, c, 4001)
	if got := (clientClose{}).Error(); got != context.Canceled.Error() {
		t.Fatal(got)
	}
}

// syncBuffer collects log output written by session goroutines.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// waitForLog waits until logs contain want.
func waitForLog(t *testing.T, logs *syncBuffer, want string) string {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if out := logs.String(); strings.Contains(out, want) {
			return out
		}
	}
	t.Fatalf("log %q not found in %s", want, logs.String())
	return ""
}

func TestStreamPanicCloses1011(t *testing.T) {
	for _, tc := range []struct {
		name string
		open openStream
	}{
		{"open", func(context.Context) (Stream, error) { panic("private open panic") }},
		{"send", func(ctx context.Context) (Stream, error) {
			return testStream{send: func([]byte) error { panic("private send panic") }, recv: waitForCancel(ctx)}, nil
		}},
		{"recv", func(context.Context) (Stream, error) {
			return testStream{recv: func() ([]byte, error) { panic("private recv panic") }}, nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := new(syncBuffer)
			s := &Server{Logger: slog.New(slog.NewTextHandler(logs, nil))}
			c := connect(t, serve(t, s, tc.open), nil)
			if tc.name == "send" {
				if err := c.WriteMessage(Text, []byte("boom")); err != nil {
					t.Fatal(err)
				}
			}
			readClose(t, c, CloseInternalError)
			out := waitForLog(t, logs, "websocket session failed")
			if !strings.Contains(out, "level=ERROR") || !strings.Contains(out, "private "+tc.name+" panic") ||
				!strings.Contains(out, "code=1011") || !strings.Contains(out, "runtime/debug.Stack") {
				t.Fatalf("log = %s", out)
			}
		})
	}
}

func TestSessionFailureLogged(t *testing.T) {
	logs := new(syncBuffer)
	s := &Server{Logger: slog.New(slog.NewTextHandler(logs, nil))}
	address := serve(t, s, func(context.Context) (Stream, error) {
		return testStream{recv: func() ([]byte, error) { return nil, errors.New("private db failure") }}, nil
	})
	readClose(t, connect(t, address, nil), CloseInternalError)
	if out := waitForLog(t, logs, "private db failure"); !strings.Contains(out, "level=ERROR") {
		t.Fatalf("log = %s", out)
	}

	// A client fault is logged at Info level.
	logs = new(syncBuffer)
	s = &Server{Logger: slog.New(slog.NewTextHandler(logs, nil)), MaxMessageBytes: 2}
	c := connect(t, serve(t, s, idle), nil)
	if err := c.WriteMessage(Text, []byte("abc")); err != nil {
		t.Fatal(err)
	}
	readClose(t, c, CloseMessageTooBig)
	if out := waitForLog(t, logs, "code=1009"); !strings.Contains(out, "level=INFO") {
		t.Fatalf("log = %s", out)
	}
}

func TestPeerGone(t *testing.T) {
	logs := new(syncBuffer)
	s := &Server{Logger: slog.New(slog.NewTextHandler(logs, nil))}
	cause := make(chan error, 1)
	address := serve(t, s, func(ctx context.Context) (Stream, error) {
		context.AfterFunc(ctx, func() { cause <- context.Cause(ctx) })
		return idle(ctx)
	})
	c := connect(t, address, nil)
	c.Close() // no close frame
	select {
	case err := <-cause:
		if !errors.Is(err, errPeerGone) || errors.Is(err, io.EOF) {
			t.Fatalf("cause = %#v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("session did not end")
	}
	if code, _ := closeReason(fmt.Errorf("%w: %w", errPeerGone, net.ErrClosed)); code != CloseGoingAway {
		t.Fatalf("close code %d", code)
	}
	// Shutdown waits for the session to finish, including its log record.
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), "session failed") {
		t.Fatalf("a peer that went away was logged: %s", logs.String())
	}
}

func TestBurstDuringSlowOpen(t *testing.T) {
	s := &Server{QueueWait: 10 * time.Millisecond}
	address := serve(t, s, func(ctx context.Context) (Stream, error) {
		time.Sleep(200 * time.Millisecond) // dialing upstream
		events := make(chan []byte, 16)
		return testStream{
			send: func(msg []byte) error { events <- msg; return nil },
			recv: func() ([]byte, error) {
				select {
				case msg := <-events:
					return msg, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		}, nil
	})
	c := connect(t, address, nil)
	for i := range 8 {
		if err := c.WriteMessage(Text, fmt.Appendf(nil, "m%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 8 {
		if _, data, err := c.ReadMessage(); err != nil || string(data) != fmt.Sprintf("m%d", i) {
			t.Fatalf("message %d = %q, %v", i, data, err)
		}
	}
}

func TestOriginBehindTLSProxy(t *testing.T) {
	address := serve(t, &Server{}, idle)
	// The proxy terminated TLS, so the request arrives over plain HTTP.
	connect(t, address, http.Header{"Origin": {"https" + strings.TrimPrefix(address, "ws")}})
}
