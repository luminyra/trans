// Package ws adapts WebSocket upgrades on net/http to full-duplex text
// message streams. It works with any router; github.com/luminyra/trans uses
// it for the WebSocket bindings of gRPC services.
//
// [Server.Serve] upgrades one request and bridges it to a [Stream]: client
// messages go to Send, Recv results go back to the client, and an empty
// client message half-closes the stream. The server bounds message sizes and
// the inbound queue, checks the origin, keeps idle sessions open with pings
// and drains sessions on [Server.Shutdown]. [Server.Upgrade] instead returns
// the [Conn] to a handler that exchanges messages itself.
//
// [Dialer] opens client connections for tests and Go programs. The package
// implements RFC 6455 with the standard library only. It negotiates no
// extensions, so messages are not compressed.
package ws

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

var errDraining = errors.New("server is draining")

// Server upgrades requests and tracks the resulting sessions until both directions
// exit. Its zero value is ready for use. Configure it before serving and share a
// single instance across routes. A Server must not be copied after first use.
type Server struct {
	// Logger records successful upgrades with the HTTP status and request
	// context, so a trace-aware handler can attach trace and span IDs. It
	// also records sessions that fail: with level Error and the cause for
	// close code 1011, including the stack of a panic in a Stream callback,
	// and with level Info for the codes caused by the client, such as 1002
	// or 1009. A nil value uses slog.Default.
	Logger *slog.Logger
	// CheckOrigin authorizes the Origin header. The default accepts
	// non-browser clients that omit Origin and browsers whose http or https
	// Origin names the request's host and port, whatever the scheme, so it
	// also works behind a proxy that terminates TLS. Supply a policy when the
	// proxy rewrites the Host header or other origins may connect.
	CheckOrigin func(*http.Request) bool
	// MaxMessageBytes limits inbound and, by default, outbound messages. Default 1 MiB.
	MaxMessageBytes int64

	// MaxWriteMessageBytes overrides the outbound limit when positive.
	MaxWriteMessageBytes int64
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
	// Subprotocols lists the subprotocols the server supports, in order of
	// preference. The handshake selects the first one the client offers in
	// Sec-WebSocket-Protocol and answers without the header when none
	// matches, as RFC 6455 section 4.2.2 requires. A Sec-WebSocket-Protocol
	// response header set before Serve or Upgrade takes precedence when the
	// client offered it. The open callback reads the selection with
	// [Subprotocol]; [Conn.Subprotocol] returns it after Upgrade.
	Subprotocols []string
	// NoHalfClose makes Serve pass an empty text message to Send like any
	// other message, so a client can send one, for example as a heartbeat.
	// By default an empty text message calls CloseSend instead.
	NoHalfClose bool

	mu       sync.Mutex
	sessions map[*session]struct{}
	draining bool
	forcing  bool
	drained  chan struct{}
}

type session struct {
	cancel context.CancelCauseFunc
	conn   *Conn // guarded by Server.mu
}

type subprotocolKey struct{}

// Subprotocol returns the subprotocol that the handshake selected, for the
// context that [Server.Serve] passes to its open callback, or "".
func Subprotocol(ctx context.Context) string {
	name, _ := ctx.Value(subprotocolKey{}).(string)
	return name
}

// Serve upgrades r and opens one upstream stream. Send and Recv run concurrently,
// each in just one direction. All stream operations must return when the
// supplied context is canceled. A Recv result of io.EOF closes normally.
// An empty client text message calls CloseSend once to half-close upstream
// input, unless NoHalfClose is set.
// Responses continue until Recv ends. Further client data closes with code 1008.
// A Send error that is ErrInvalidMessage closes with 1007, and an error that
// is a [CloseCoder] with one of the codes it lists closes with that code.
// Other callback errors, and a panic in a callback, close with 1011 and a
// generic reason. Messages that arrive while open runs wait for it; QueueWait
// applies once the stream is open.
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

	conn, err := s.upgrade(w, r)
	if status, ok := errors.AsType[statusError](err); ok {
		w.Header().Set("Sec-WebSocket-Version", "13")
		reject(w, int(status))
		return
	}
	if err != nil {
		return
	}
	defer conn.Close()
	s.mu.Lock()
	current.conn = conn
	forcing := s.forcing
	s.mu.Unlock()
	s.logger().LogAttrs(ctx, slog.LevelInfo, "websocket upgrade",
		slog.GroupAttrs("request", slog.String("path", r.URL.Path)),
		slog.GroupAttrs("response", slog.Int("status", http.StatusSwitchingProtocols)))
	if forcing {
		return
	}
	s.bridge(context.WithValue(ctx, subprotocolKey{}, conn.Subprotocol()), cancel, conn, open)
}

// upgrade completes the handshake with the server's settings.
func (s *Server) upgrade(w http.ResponseWriter, r *http.Request) (*Conn, error) {
	policy := s.CheckOrigin
	if policy == nil {
		policy = sameOrigin
	}
	conn, err := upgrade(w, r, handshakeHeaders(w.Header(), r, s.Subprotocols), policy, s.writeTimeout(), s.messageLimit())
	if err == nil && s.MaxWriteMessageBytes > 0 {
		conn.writeLimit = s.MaxWriteMessageBytes
	}
	return conn, err
}

// Upgrade completes the handshake for r and returns the connection, for
// handlers that exchange messages themselves instead of through a [Stream].
// It applies the same origin check, subprotocol selection, message limit
// and write timeout as Serve, and sends pings every PingInterval. The
// connection answers close frames, and counts as a session until it is
// closed: Drain sends it a going-away close frame, and Shutdown waits for
// it and closes it when its context expires. Close the connection when
// done, also after reading the peer's *CloseError. ReadTimeout does not
// apply; use [Conn.SetReadDeadline].
//
// When the handshake is rejected (403, 503 or a malformed upgrade), Upgrade
// has written RFC 9457 problem details and returns an error with an
// HTTPStatus() int method. Any other error means that the connection was
// taken over and is closed.
func (s *Server) Upgrade(w http.ResponseWriter, r *http.Request) (*Conn, error) {
	current := &session{}
	current.cancel = func(error) {
		// Drain, which holds s.mu: ask the peer to close; the caller's
		// reads see its reply.
		if c := current.conn; c != nil {
			go c.writeClose(CloseGoingAway, "server shutting down", time.Now().Add(s.writeTimeout()))
		}
	}
	if !s.admit(current) {
		writeProblem(w, http.StatusServiceUnavailable)
		return nil, statusError(http.StatusServiceUnavailable)
	}
	conn, err := s.upgrade(w, r)
	if status, ok := errors.AsType[statusError](err); ok {
		s.release(current)
		w.Header().Set("Sec-WebSocket-Version", "13")
		writeProblem(w, int(status))
		return nil, err
	}
	if err != nil {
		s.release(current)
		return nil, err
	}
	conn.autoReply = true
	conn.controlTimeout = s.writeTimeout()
	conn.onClose = func() { s.release(current) }
	s.mu.Lock()
	current.conn = conn
	forcing, draining := s.forcing, s.draining
	s.mu.Unlock()
	if forcing {
		conn.Close()
		return nil, net.ErrClosed
	}
	if draining {
		// Drain ran during the handshake, before the connection was known.
		current.cancel(errDraining)
	}
	s.logger().LogAttrs(r.Context(), slog.LevelInfo, "websocket upgrade",
		slog.GroupAttrs("request", slog.String("path", r.URL.Path)),
		slog.GroupAttrs("response", slog.Int("status", http.StatusSwitchingProtocols)))
	if interval := s.pingInterval(); interval > 0 {
		go s.keepAlive(conn, interval)
	}
	return conn, nil
}

// keepAlive pings an upgraded connection until it closes or a ping fails.
func (s *Server) keepAlive(conn *Conn, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-conn.closed:
			return
		case <-ticker.C:
			if err := conn.writeFrame(opPing, nil, time.Now().Add(s.writeTimeout())); err != nil {
				_ = conn.Close()
				return
			}
		}
	}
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
	title := text
	if status == 499 {
		title = "Client Closed Request" // as trans writes it
	}
	_ = json.MarshalWrite(w, struct {
		Title  string `json:"title"`
		Status int    `json:"status"`
		Detail string `json:"detail"`
		Code   string `json:"code"`
	}{title, status, text, problemCode(status)})
	_, _ = io.WriteString(w, "\n")
}

// problemCode returns the gRPC code name that trans uses for an HTTP error
// status. It is a copy of the root module's mapping, kept identical by
// TestProblemMatchesTrans.
func problemCode(status int) string {
	switch status {
	case http.StatusBadRequest, http.StatusUnsupportedMediaType:
		return "INVALID_ARGUMENT"
	case http.StatusUnauthorized:
		return "UNAUTHENTICATED"
	case http.StatusForbidden:
		return "PERMISSION_DENIED"
	case http.StatusNotFound:
		return "NOT_FOUND"
	case http.StatusConflict:
		return "ABORTED"
	case http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return "UNIMPLEMENTED"
	case http.StatusRequestEntityTooLarge, http.StatusTooManyRequests:
		return "RESOURCE_EXHAUSTED"
	case http.StatusServiceUnavailable:
		return "UNAVAILABLE"
	case http.StatusGatewayTimeout:
		return "DEADLINE_EXCEEDED"
	}
	if status < 500 {
		return "INVALID_ARGUMENT"
	}
	return "INTERNAL"
}

func sameOrigin(r *http.Request) bool {
	origin, ok := requestOrigin(r)
	if !ok || origin == nil {
		return ok
	}
	// The scheme is not compared: behind a proxy that terminates TLS the
	// request arrives over plain HTTP from an https origin.
	return origin.matches(&url.URL{Host: r.Host}, origin.defaultPort)
}

// AllowOrigins returns a CheckOrigin policy that accepts browsers whose
// Origin is one of origins, given as "https://app.example.com" or
// "http://localhost:3000", and non-browser clients that send no Origin. It
// compares as the default policy does: the host ignoring case and the port,
// a missing port meaning the default port of the scheme, but not the
// scheme itself. It panics if an origin is not of that form.
func AllowOrigins(origins ...string) func(*http.Request) bool {
	allowed := make([]*origin, 0, len(origins))
	for _, value := range origins {
		o, ok := parseOrigin(value)
		if !ok {
			panic("ws: invalid origin " + strconv.Quote(value))
		}
		allowed = append(allowed, o)
	}
	return func(r *http.Request) bool {
		got, ok := requestOrigin(r)
		if !ok || got == nil {
			return ok
		}
		for _, want := range allowed {
			if got.matches(want.url, want.defaultPort) {
				return true
			}
		}
		return false
	}
}

// origin is a parsed http or https origin.
type origin struct {
	url         *url.URL
	defaultPort string // of its scheme
}

// requestOrigin parses r's Origin header. It returns nil and true when the
// header is absent, and false when it is repeated or not an http or https
// origin.
func requestOrigin(r *http.Request) (*origin, bool) {
	values := r.Header.Values("Origin")
	switch len(values) {
	case 0:
		return nil, true
	case 1:
		return parseOrigin(values[0])
	}
	return nil, false
}

func parseOrigin(value string) (*origin, bool) {
	u, err := url.Parse(value)
	if err != nil || u.User != nil || u.Host == "" || u.Opaque != "" ||
		u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, false
	}
	port := map[string]string{"http": "80", "https": "443"}[u.Scheme]
	if port == "" {
		return nil, false
	}
	return &origin{url: u, defaultPort: port}, true
}

// matches reports whether o names the host and port of target, a missing
// port meaning o's default port in o and otherDefault in target.
func (o *origin) matches(target *url.URL, otherDefault string) bool {
	effective := func(u *url.URL, fallback string) string {
		if p := u.Port(); p != "" {
			return p
		}
		return fallback
	}
	return strings.EqualFold(o.url.Hostname(), target.Hostname()) &&
		effective(o.url, o.defaultPort) == effective(target, otherDefault)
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
		s.forcing = true
		var conns []*Conn
		for session := range s.sessions {
			if session.conn != nil {
				conns = append(conns, session.conn)
			}
		}
		s.mu.Unlock()
		// Close outside the lock: a connection from Upgrade releases its
		// session as it closes.
		for _, conn := range conns {
			conn.Close()
		}
		return ctx.Err()
	}
}

func (s *Server) logger() *slog.Logger {
	if s.Logger != nil {
		return s.Logger
	}
	return slog.Default()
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
