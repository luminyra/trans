// Package ws adapts WebSocket upgrades on net/http to full-duplex text
// message streams. It works with any router; github.com/luminyra/trans uses
// it for the WebSocket bindings of gRPC services.
//
// [Server.Serve] upgrades one request and bridges it to a [Stream]: client
// messages go to Send, Recv results go back to the client, and an empty
// client message half-closes the stream. The server bounds message sizes and
// the inbound queue, checks the origin, keeps idle sessions open with pings
// and drains sessions on [Server.Shutdown].
package ws

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

var errDraining = errors.New("server is draining")

// Server upgrades requests and tracks the resulting sessions until both directions
// exit. Its zero value is ready for use. Configure it before serving and share a
// single instance across routes. A Server must not be copied after first use.
type Server struct {
	// Logger records successful upgrades with the HTTP status and request
	// context, so a trace-aware handler can attach trace and span IDs.
	// A nil value uses slog.Default.
	Logger *slog.Logger
	// CheckOrigin authorizes the Origin header. The default accepts same-origin
	// browsers and non-browser clients that omit Origin. Behind a TLS-terminating
	// proxy, supply a policy that recognizes the configured public origin.
	CheckOrigin func(*http.Request) bool
	// MaxMessageBytes limits both inbound and outbound messages. Default 1 MiB.
	MaxMessageBytes int64
	// ReadTimeout bounds how long the peer may stay silent: a message or a
	// pong resets it. Keep it above PingInterval so that pongs arrive in time.
	// A non-positive value uses twice PingInterval, or allows idle sessions
	// when pings are disabled.
	ReadTimeout time.Duration
	// PingInterval is the time between ping frames, which keep idle sessions
	// open through proxies and let the server detect peers that went away.
	// Browsers answer pings on their own. Zero uses 30 seconds; a negative
	// value disables pings.
	PingInterval time.Duration
	// WriteTimeout bounds individual writes. Default 10 seconds.
	WriteTimeout time.Duration
	// QueueWait bounds how long a full inbound queue may wait for the gRPC
	// sender to make room. A non-positive value uses 250 milliseconds.
	QueueWait time.Duration

	mu       sync.Mutex
	sessions map[*session]struct{}
	draining bool
	forcing  bool
	drained  chan struct{}
}

type session struct {
	cancel context.CancelCauseFunc
	conn   *websocket.Conn // guarded by Server.mu
}

// Serve upgrades r and opens one upstream stream. Send and Recv run concurrently,
// each in just one direction. All stream operations must return when the
// supplied context is canceled. A Recv result of io.EOF closes normally.
// An empty client text message calls CloseSend once to half-close upstream input.
// Responses continue until Recv ends. Further client data closes with code 1008.
// A Send error that is ErrInvalidMessage, or a [CloseCoder] with code 1007,
// closes with 1007. Other callback errors close with a generic reason.
//
// Authenticate requests with HTTP middleware in front of Serve, as for any
// other route. A rejected handshake (403, 503 or a malformed upgrade) is
// passed to onError as an error with an HTTPStatus() int method; nil writes RFC 9457
// problem details.
func (s *Server) Serve(w http.ResponseWriter, r *http.Request, open func(context.Context) (Stream, error), onError func(http.ResponseWriter, *http.Request, error)) {
	reject := func(w http.ResponseWriter, status int) {
		if onError != nil {
			onError(w, r, statusError(status))
			return
		}
		writeProblem(w, status)
	}
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	current := &session{cancel: cancel}
	if !s.admit(current) {
		reject(w, http.StatusServiceUnavailable)
		return
	}
	defer s.release(current)

	policy := s.CheckOrigin
	if policy == nil {
		policy = sameOrigin
	}
	upgrader := websocket.Upgrader{
		CheckOrigin: policy, HandshakeTimeout: s.writeTimeout(),
		Error: func(w http.ResponseWriter, _ *http.Request, status int, _ error) {
			w.Header().Set("Sec-WebSocket-Version", "13")
			reject(w, status)
		},
	}
	headers := handshakeHeaders(w.Header(), r)
	conn, err := upgrader.Upgrade(upgradeWriter{w}, r, headers)
	if err != nil {
		return
	}
	defer conn.Close()
	s.mu.Lock()
	current.conn = conn
	forcing := s.forcing
	s.mu.Unlock()
	logger := s.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.LogAttrs(ctx, slog.LevelInfo, "websocket upgrade",
		slog.GroupAttrs("request", slog.String("path", r.URL.Path)),
		slog.GroupAttrs("response", slog.Int("status", http.StatusSwitchingProtocols)))
	if forcing {
		return
	}
	s.bridge(ctx, cancel, conn, open)
}

// statusError is a rejected handshake with an HTTP status.
type statusError int

func (e statusError) Error() string   { return http.StatusText(int(e)) }
func (e statusError) HTTPStatus() int { return int(e) }

// writeProblem writes an RFC 9457 problem in the format the trans gateway
// and the sse server use for their own errors.
func writeProblem(w http.ResponseWriter, status int) {
	w.Header().Del("Content-Length")
	w.Header().Set("Content-Type", "application/problem+json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	text := http.StatusText(status)
	_ = json.MarshalWrite(w, struct {
		Title  string `json:"title"`
		Status int    `json:"status"`
		Detail string `json:"detail"`
		Code   string `json:"code"`
	}{text, status, text, problemCode(status)})
	_, _ = io.WriteString(w, "\n")
}

// problemCode returns the gRPC code name the trans gateway uses for a
// rejected handshake's status.
func problemCode(status int) string {
	switch status {
	case http.StatusForbidden:
		return "PERMISSION_DENIED"
	case http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return "UNIMPLEMENTED"
	case http.StatusServiceUnavailable:
		return "UNAVAILABLE"
	}
	if status < 500 {
		return "INVALID_ARGUMENT"
	}
	return "INTERNAL"
}

// upgradeWriter preserves hijacking through ResponseWriter middleware that
// implements Unwrap, including access logging middleware.
type upgradeWriter struct{ http.ResponseWriter }

func (w upgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return http.NewResponseController(w.ResponseWriter).Hijack()
}

func sameOrigin(r *http.Request) bool {
	values := r.Header.Values("Origin")
	if len(values) == 0 {
		return true
	}
	if len(values) != 1 {
		return false
	}
	origin, err := url.Parse(values[0])
	if err != nil || origin.User != nil || origin.Host == "" || origin.Opaque != "" ||
		origin.Path != "" || origin.RawQuery != "" || origin.Fragment != "" {
		return false
	}
	scheme, port := "http", "80"
	if r.TLS != nil {
		scheme, port = "https", "443"
	}
	request := url.URL{Host: r.Host}
	effectivePort := func(u *url.URL) string {
		if p := u.Port(); p != "" {
			return p
		}
		return port
	}
	return origin.Scheme == scheme && strings.EqualFold(origin.Hostname(), request.Hostname()) &&
		effectivePort(origin) == effectivePort(&request)
}

func (s *Server) admit(current *session) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining {
		return false
	}
	if s.sessions == nil {
		s.sessions = make(map[*session]struct{})
	}
	s.sessions[current] = struct{}{}
	return true
}

func (s *Server) release(current *session) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sessions, current)
	if s.draining && len(s.sessions) == 0 {
		close(s.drained)
	}
}

// Drain rejects new upgrades and requests a going-away close on active sessions.
// It may be called repeatedly or concurrently with Shutdown.
func (s *Server) Drain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining {
		return
	}
	s.draining = true
	s.drained = make(chan struct{})
	if len(s.sessions) == 0 {
		close(s.drained)
	}
	for session := range s.sessions {
		session.cancel(errDraining)
	}
}

// Shutdown drains the server and waits for active handshakes and streams.
// If ctx expires, Shutdown forcibly closes remaining connections and returns ctx.Err().
func (s *Server) Shutdown(ctx context.Context) error {
	s.Drain()
	select {
	case <-s.drained:
		return nil
	case <-ctx.Done():
		s.mu.Lock()
		defer s.mu.Unlock()
		s.forcing = true
		for session := range s.sessions {
			if session.conn != nil {
				session.conn.Close()
			}
		}
		return ctx.Err()
	}
}

func (s *Server) writeTimeout() time.Duration {
	if s.WriteTimeout > 0 {
		return s.WriteTimeout
	}
	return 10 * time.Second
}

func (s *Server) pingInterval() time.Duration {
	switch {
	case s.PingInterval < 0:
		return 0
	case s.PingInterval == 0:
		return 30 * time.Second
	}
	return s.PingInterval
}

// idleTimeout is how long a session may go without a message or a pong.
func (s *Server) idleTimeout() time.Duration {
	if s.ReadTimeout > 0 {
		return s.ReadTimeout
	}
	return 2 * s.pingInterval()
}

func (s *Server) messageLimit() int64 {
	if s.MaxMessageBytes > 0 {
		return s.MaxMessageBytes
	}
	return 1 << 20
}
