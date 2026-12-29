package ws

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestSubprotocols(t *testing.T) {
	selected := make(chan string, 1)
	s := &Server{Subprotocols: []string{"v2.chat", "v1.chat", "bad name"}}
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if preset := r.URL.Query().Get("preset"); preset != "" {
			w.Header().Set("Sec-WebSocket-Protocol", preset)
		}
		s.Serve(w, r, func(ctx context.Context) (Stream, error) {
			selected <- Subprotocol(ctx)
			return idle(ctx)
		}, nil)
	}))
	defer h.Close()
	address := "ws" + strings.TrimPrefix(h.URL, "http")
	for _, tc := range []struct {
		name   string
		offer  []string
		preset string
		want   string
	}{
		{"server preference wins", []string{"v1.chat, v2.chat"}, "", "v2.chat"},
		{"only offer", []string{"v1.chat"}, "", "v1.chat"},
		{"case sensitive", []string{"V2.CHAT"}, "", ""},
		{"no match", []string{"mqtt"}, "", ""},
		{"no offer", nil, "", ""},
		{"invalid supported name is never chosen", []string{"bad name"}, "", ""},
		{"preset header wins", []string{"v2.chat", "mqtt"}, "mqtt", "mqtt"},
		{"preset not offered", []string{"v2.chat"}, "mqtt", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			headers := http.Header{}
			for _, v := range tc.offer {
				headers.Add("Sec-WebSocket-Protocol", v)
			}
			url := address
			if tc.preset != "" {
				url += "?preset=" + tc.preset
			}
			c, resp, err := (&Dialer{Header: headers}).Dial(t.Context(), url)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if got := resp.Header.Values("Sec-WebSocket-Protocol"); strings.Join(got, ",") != tc.want || c.Subprotocol() != tc.want {
				t.Fatalf("header %q, conn %q, want %q", got, c.Subprotocol(), tc.want)
			}
			select {
			case got := <-selected:
				if got != tc.want {
					t.Fatalf("Subprotocol(ctx) = %q, want %q", got, tc.want)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("open not called")
			}
		})
	}
	if Subprotocol(context.Background()) != "" {
		t.Fatal("subprotocol outside a session")
	}
}

func TestNoHalfClose(t *testing.T) {
	received := make(chan string, 3)
	s := &Server{NoHalfClose: true}
	address := serve(t, s, func(ctx context.Context) (Stream, error) {
		return testStream{
			send:      func(p []byte) error { received <- string(p); return nil },
			recv:      waitForCancel(ctx),
			closeSend: func() error { t.Error("CloseSend called"); return nil },
		}, nil
	})
	c := connect(t, address, nil)
	for _, m := range []string{"", "data", ""} {
		if err := c.WriteMessage(Text, []byte(m)); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{"", "data", ""} {
		select {
		case got := <-received:
			if got != want {
				t.Fatalf("Send(%q), want %q", got, want)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("message not sent")
		}
	}
}

type reasonError struct {
	code   int
	reason string
}

func (e reasonError) Error() string                { return "private detail" }
func (e reasonError) WebSocketCloseCode() int      { return e.code }
func (e reasonError) WebSocketCloseReason() string { return e.reason }

func TestCloseReason(t *testing.T) {
	long := strings.Repeat("é", 70) // 140 bytes
	for _, tc := range []struct {
		name   string
		err    error
		code   int
		reason string
	}{
		{"application", reasonError{4401, "token expired"}, 4401, "token expired"},
		{"registered", reasonError{1008, "quota exceeded"}, 1008, "quota exceeded"},
		{"empty keeps generic", reasonError{1013, ""}, 1013, "try again later"},
		{"invalid UTF-8 keeps generic", reasonError{1008, "bad\xff"}, 1008, "policy violation"},
		{"cut at a character", reasonError{4000, long}, 4000, strings.Repeat("é", 61)},
		{"unaccepted code ignores reason", reasonError{3001, "secret"}, 1011, "stream failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			address := serve(t, &Server{}, func(ctx context.Context) (Stream, error) { return nil, tc.err })
			c := connect(t, address, nil)
			_, _, err := c.ReadMessage()
			closed, ok := errors.AsType[*CloseError](err)
			if !ok || closed.Code != tc.code || closed.Reason != tc.reason {
				t.Fatalf("close = %v", err)
			}
		})
	}
	if got := truncateUTF8("ab€", 4); got != "ab" || !utf8.ValidString(got) {
		t.Fatalf("truncate = %q", got)
	}
	if got := truncateUTF8("€", 0); got != "" {
		t.Fatalf("truncate to zero = %q", got)
	}
}

func TestAllowOrigins(t *testing.T) {
	allow := AllowOrigins("https://app.example.com", "http://localhost:3000")
	for _, tc := range []struct {
		origin []string
		ok     bool
	}{
		{nil, true},
		{[]string{"https://APP.example.com"}, true},
		{[]string{"https://app.example.com:443"}, true},
		{[]string{"http://localhost:3000"}, true},
		{[]string{"http://localhost"}, false},
		{[]string{"https://evil.example.com"}, false},
		{[]string{"https://app.example.com/path"}, false},
		{[]string{"null"}, false},
		{[]string{"https://app.example.com", "https://app.example.com"}, false},
	} {
		r := httptest.NewRequest("GET", "http://api.example.com/ws", nil)
		for _, v := range tc.origin {
			r.Header.Add("Origin", v)
		}
		if got := allow(r); got != tc.ok {
			t.Errorf("%v = %t", tc.origin, got)
		}
	}
	defer func() {
		if recover() == nil {
			t.Fatal("invalid origin accepted")
		}
	}()
	AllowOrigins("app.example.com")
}

func upgradeServer(t *testing.T, s *Server, handle func(*Conn)) string {
	t.Helper()
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := s.Upgrade(w, r)
		if err != nil {
			return
		}
		defer c.Close()
		handle(c)
	}))
	t.Cleanup(h.Close)
	return "ws" + strings.TrimPrefix(h.URL, "http")
}

func TestUpgradeEcho(t *testing.T) {
	s := &Server{Subprotocols: []string{"echo"}, PingInterval: 10 * time.Millisecond}
	address := upgradeServer(t, s, func(c *Conn) {
		// After the last echo, report the first pong; the client answers
		// pings from ReadMessage. onPong runs on this goroutine.
		armed := false
		c.onPong = func() {
			if armed {
				armed = false
				_ = c.WriteMessage(Text, []byte("pong"))
			}
		}
		for {
			kind, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			if err := c.WriteMessage(kind, append([]byte(c.Subprotocol()+":"), data...)); err != nil {
				return
			}
			armed = len(data) == 0
		}
	})
	c, _, err := (&Dialer{Subprotocols: []string{"echo"}}).Dial(t.Context(), address)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	// An empty text message is ordinary data on an upgraded connection.
	for _, m := range []string{"hi", ""} {
		if err := c.WriteMessage(Text, []byte(m)); err != nil {
			t.Fatal(err)
		}
		if _, data, err := c.ReadMessage(); err != nil || string(data) != "echo:"+m {
			t.Fatalf("echo = %q, %v", data, err)
		}
	}
	// Pings are answered by ReadMessage.
	if _, data, err := c.ReadMessage(); err != nil || string(data) != "pong" {
		t.Fatalf("pong report = %q, %v", data, err)
	}
	if err := c.WriteClose(CloseNormal, "bye"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.ReadMessage(); !errors.As(err, new(*CloseError)) || err.(*CloseError).Code != CloseNormal {
		t.Fatalf("server did not answer the close: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatalf("closed connection still counted: %v", err)
	}
}

func TestUpgradeDrainAndShutdown(t *testing.T) {
	entered := make(chan struct{})
	s := &Server{PingInterval: -1}
	address := upgradeServer(t, s, func(c *Conn) {
		close(entered)
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	})
	c := connect(t, address, nil)
	await(t, entered)
	s.Drain()
	readClose(t, c, CloseGoingAway) // the client answers the close
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRecorder()
	if _, err := s.Upgrade(r, httptest.NewRequest("GET", "/", nil)); r.Code != http.StatusServiceUnavailable || err == nil {
		t.Fatalf("upgrade while draining = %d, %v", r.Code, err)
	}
}

func TestUpgradeForceShutdown(t *testing.T) {
	entered := make(chan struct{})
	s := &Server{PingInterval: -1}
	address := upgradeServer(t, s, func(c *Conn) {
		close(entered)
		<-c.closed
	})
	c := connect(t, address, nil)
	await(t, entered)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := s.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Shutdown = %v", err)
	}
	// The going-away close may arrive before the connection drops.
	if _, _, err := c.ReadMessage(); err == nil {
		t.Fatal("peer still connected")
	}
	ctx, cancel = context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestUpgradeRejected(t *testing.T) {
	s := &Server{}
	r := httptest.NewRequest("GET", "/", nil)
	w := httptest.NewRecorder()
	_, err := s.Upgrade(w, r)
	status, ok := errors.AsType[interface {
		error
		HTTPStatus() int
	}](err)
	if !ok || status.HTTPStatus() != http.StatusBadRequest || w.Code != http.StatusBadRequest ||
		w.Header().Get("Content-Type") != "application/problem+json" || w.Header().Get("Sec-WebSocket-Version") != "13" {
		t.Fatalf("rejection = %v, %d %v", err, w.Code, w.Header())
	}
	// A failed hijack after a valid handshake request.
	r = httptest.NewRequest("GET", "/", nil)
	for k, v := range map[string]string{"Connection": "Upgrade", "Upgrade": "websocket", "Sec-WebSocket-Version": "13", "Sec-WebSocket-Key": "dGhlIHNhbXBsZSBub25jZQ=="} {
		r.Header.Set(k, v)
	}
	w = httptest.NewRecorder()
	if _, err := s.Upgrade(w, r); err == nil || w.Code != http.StatusInternalServerError {
		t.Fatalf("hijack failure = %v, %d", err, w.Code)
	}
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatalf("rejected upgrades still counted: %v", err)
	}
}

func TestDirectionalLimits(t *testing.T) {
	s := &Server{MaxMessageBytes: 2, MaxWriteMessageBytes: 4}
	address := upgradeServer(t, s, func(c *Conn) {
		if err := c.WriteMessage(Text, []byte("12345")); !errors.Is(err, errMessageTooBig) {
			t.Errorf("oversized write = %v", err)
		}
		if err := c.WriteMessages(Text, [][]byte{nil, []byte("12345")}); !errors.Is(err, errMessageTooBig) {
			t.Errorf("oversized batch = %v", err)
		}
		if err := c.WriteMessages(Text, [][]byte{[]byte("1234")}); err != nil {
			t.Error(err)
		}
		if _, _, err := c.ReadMessage(); !errors.Is(err, errMessageTooBig) {
			t.Errorf("oversized read = %v", err)
		}
	})
	c := connect(t, address, nil)
	if _, data, err := c.ReadMessage(); err != nil || string(data) != "1234" {
		t.Fatalf("batch = %q, %v", data, err)
	}
	if err := c.WriteMessage(Text, []byte("123")); err != nil {
		t.Fatal(err)
	}
	readClose(t, c, CloseMessageTooBig)
}

func TestStreamWriteLimit(t *testing.T) {
	s := &Server{MaxMessageBytes: 8, MaxWriteMessageBytes: 4}
	address := serve(t, s, func(context.Context) (Stream, error) {
		return testStream{recv: func() ([]byte, error) { return []byte("12345"), nil }}, nil
	})
	readClose(t, connect(t, address, nil), CloseMessageTooBig)
}
