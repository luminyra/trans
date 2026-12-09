package ws

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// handshakeServer answers the opening handshake with respond, which writes
// a raw HTTP response for the request it is given.
func handshakeServer(t *testing.T, respond func(w io.Writer, r *http.Request)) string {
	t.Helper()
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		respond(rw, r)
		rw.Flush()
	}))
	t.Cleanup(h.Close)
	return "ws" + strings.TrimPrefix(h.URL, "http")
}

func switching(r *http.Request, extra string) string {
	return "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " +
		acceptKey(r.Header.Get("Sec-Websocket-Key")) + "\r\n" + extra + "\r\n"
}

func TestDialRejectsBadHandshakes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response func(r *http.Request) string
	}{
		{"status", func(*http.Request) string {
			return "HTTP/1.1 401 Unauthorized\r\nContent-Length: 2000\r\n\r\n" + strings.Repeat("x", 2000)
		}},
		{"upgrade", func(r *http.Request) string {
			return strings.Replace(switching(r, ""), "Upgrade: websocket\r\n", "", 1)
		}},
		{"accept", func(*http.Request) string {
			return "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: wrong\r\n\r\n"
		}},
		{"extension", func(r *http.Request) string { return switching(r, "Sec-WebSocket-Extensions: permessage-deflate\r\n") }},
		{"subprotocol", func(r *http.Request) string { return switching(r, "Sec-WebSocket-Protocol: other\r\n") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			address := handshakeServer(t, func(w io.Writer, r *http.Request) { io.WriteString(w, tc.response(r)) })
			conn, resp, err := (&Dialer{Subprotocols: []string{"json"}}).Dial(t.Context(), address)
			if conn != nil || resp == nil || !errors.Is(err, errHandshake) {
				t.Fatalf("Dial = %v, %v, %v", conn, resp, err)
			}
			body, _ := io.ReadAll(resp.Body)
			if tc.name == "status" && (resp.StatusCode != 401 || len(body) != 1<<10) {
				t.Fatalf("status %d, %d body bytes", resp.StatusCode, len(body))
			}
		})
	}
}

func TestDialRequest(t *testing.T) {
	seen := make(chan *http.Request, 1)
	address := handshakeServer(t, func(w io.Writer, r *http.Request) {
		seen <- r
		io.WriteString(w, switching(r, "Sec-WebSocket-Protocol: proto\r\n"))
	})
	d := Dialer{
		Header:       http.Header{"Host": {"public.example"}, "authorization": {"Bearer t"}, "Sec-WebSocket-Protocol": {"json"}},
		Subprotocols: []string{"proto", "other"},
	}
	conn, resp, err := d.Dial(t.Context(), address+"/path?q=1")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	r := <-seen
	if r.Host != "public.example" || r.Header.Get("Authorization") != "Bearer t" || r.URL.RequestURI() != "/path?q=1" ||
		strings.Join(r.Header.Values("Sec-Websocket-Protocol"), "|") != "json|proto, other" {
		t.Fatalf("request %s %s %v", r.Host, r.URL, r.Header)
	}
	if resp.StatusCode != 101 || conn.Subprotocol() != "proto" {
		t.Fatalf("status %d, subprotocol %q", resp.StatusCode, conn.Subprotocol())
	}
}

func TestDialErrors(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name, url string
		dialer    Dialer
	}{
		{"parse", "ws://%zz", Dialer{}},
		{"scheme", "http://localhost", Dialer{}},
		{"credentials", "ws://user:pass@localhost", Dialer{}},
		{"reserved header", "ws://localhost", Dialer{Header: http.Header{"Sec-Websocket-Key": {"x"}}}},
		{"refused", "ws://127.0.0.1:1", Dialer{}},
	} {
		if _, _, err := tc.dialer.Dial(ctx, tc.url); err == nil {
			t.Errorf("%s: Dial succeeded", tc.name)
		}
	}

	// A server that never answers runs into HandshakeTimeout.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			defer conn.Close()
		}
	}()
	start := time.Now()
	_, _, err = (&Dialer{HandshakeTimeout: 50 * time.Millisecond}).Dial(ctx, "ws://"+ln.Addr().String())
	if timeout, ok := errors.AsType[net.Error](err); !ok || !timeout.Timeout() || time.Since(start) > time.Second {
		t.Fatalf("Dial = %v after %v", err, time.Since(start))
	}
	canceled, cancel := context.WithCancel(ctx)
	go func() { time.Sleep(20 * time.Millisecond); cancel() }()
	if _, _, err = new(Dialer).Dial(canceled, "ws://"+ln.Addr().String()); err == nil {
		t.Fatal("Dial ignored cancellation")
	}
	if _, _, err = new(Dialer).Dial(canceled, "wss://"+ln.Addr().String()); err == nil {
		t.Fatal("TLS dial ignored cancellation")
	}
}

func TestDialTLS(t *testing.T) {
	s := new(Server)
	h := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.Serve(w, r, func(ctx context.Context) (Stream, error) {
			return echoStream{ctx, make(chan []byte, 1)}, nil
		}, nil)
	}))
	defer h.Close()
	defer s.Shutdown(context.Background())
	d := Dialer{TLSConfig: h.Client().Transport.(*http.Transport).TLSClientConfig}
	conn, _, err := d.Dial(t.Context(), "wss"+strings.TrimPrefix(h.URL, "https"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.WriteMessage(Text, []byte("secure")); err != nil {
		t.Fatal(err)
	}
	if _, data, err := conn.ReadMessage(); err != nil || string(data) != "secure" {
		t.Fatalf("echo %q, %v", data, err)
	}
	// The default configuration does not trust the test certificate.
	if _, _, err := new(Dialer).Dial(t.Context(), "wss"+strings.TrimPrefix(h.URL, "https")); err == nil {
		t.Fatal("untrusted certificate accepted")
	}
}

func TestDialMessageLimit(t *testing.T) {
	address := serve(t, &Server{MaxMessageBytes: 64}, func(ctx context.Context) (Stream, error) {
		return testStream{recv: func() ([]byte, error) { return []byte("larger than eight"), nil }}, nil
	})
	conn, _, err := (&Dialer{MaxMessageBytes: 8}).Dial(t.Context(), address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, _, err := conn.ReadMessage(); !errors.Is(err, errMessageTooBig) {
		t.Fatalf("read = %v", err)
	}
}

// TestUpgradeRequests covers the handshake checks that need a real request.
func TestUpgradeRequests(t *testing.T) {
	valid := func() *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/socket", nil)
		r.Header.Set("Connection", "keep-alive, Upgrade")
		r.Header.Set("Upgrade", "websocket")
		r.Header.Set("Sec-WebSocket-Version", "13")
		r.Header.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
		return r
	}
	for _, tc := range []struct {
		name   string
		change func(*http.Request)
		want   int
	}{
		{"method", func(r *http.Request) { r.Method = http.MethodPost }, 405},
		{"version", func(r *http.Request) { r.Header.Set("Sec-WebSocket-Version", "8") }, 400},
		{"key", func(r *http.Request) { r.Header.Set("Sec-WebSocket-Key", "c2hvcnQ=") }, 400},
		{"upgrade", func(r *http.Request) { r.Header.Set("Upgrade", "h2c") }, 400},
		{"no hijacker", func(*http.Request) {}, 500},
	} {
		r := valid()
		tc.change(r)
		w := httptest.NewRecorder()
		new(Server).Serve(w, r, idle, nil)
		if w.Code != tc.want || w.Header().Get("Sec-WebSocket-Version") != "13" {
			t.Errorf("%s: status %d, headers %v", tc.name, w.Code, w.Header())
		}
	}
	if got := acceptKey("dGhlIHNhbXBsZSBub25jZQ=="); got != "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=" {
		t.Fatalf("accept key %s", got) // RFC 6455 section 1.3
	}
}

// TestFramesWithRequest checks that a frame sent in the same packet as the
// request is not lost in the server's request buffer.
func TestFramesWithRequest(t *testing.T) {
	address := serve(t, new(Server), func(ctx context.Context) (Stream, error) {
		return echoStream{ctx, make(chan []byte, 1)}, nil
	})
	conn, err := net.Dial("tcp", strings.TrimPrefix(address, "ws://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	request := "GET / HTTP/1.1\r\nHost: test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n" +
		"Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n"
	if _, err := conn.Write(append([]byte(request), clientFrame(opText, []byte("early"))...)); err != nil {
		t.Fatal(err)
	}
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	r := bufio.NewReader(conn)
	resp, err := http.ReadResponse(r, nil)
	if err != nil || resp.StatusCode != 101 {
		t.Fatalf("response %v, %v", resp, err)
	}
	if _, op, payload, masked := decodeFrame(t, r); op != opText || string(payload) != "early" || masked {
		t.Fatalf("echo %d %q masked=%t", op, payload, masked)
	}
}
