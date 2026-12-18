// Package sse serves cancellable UTF-8 Server-Sent Event subscriptions over
// net/http. It uses only the standard library and works with any router;
// github.com/luminyra/trans uses it for the SSE bindings of gRPC services.
//
// [Server.Serve] runs one subscription: the callback sends events with an
// [Emitter] until it returns or the client goes away. The server delays the
// response briefly so that an early error can still be returned as an HTTP
// error, sends heartbeat comments while the stream is idle, and drains active
// subscriptions on [Server.Shutdown]. [Server.ServeEvents] also sends event
// types, and [Server.Retry] sets the browser's reconnection delay.
package sse

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// Server manages active subscriptions. Its zero value is ready to use.
// Configure timeouts before serving.
type Server struct {
	// WriteTimeout bounds each frame write. A non-positive value uses 10 seconds.
	WriteTimeout time.Duration
	// InitialResponseDelay bounds how long an idle stream waits before it
	// flushes a comment. Zero uses 250 milliseconds. A negative value waits
	// for the callback to send an event or return.
	InitialResponseDelay time.Duration
	// HeartbeatInterval is the idle time between comment frames on an open
	// stream. Zero uses 15 seconds. A negative value disables heartbeats.
	HeartbeatInterval time.Duration
	// Retry, when positive, is sent in the stream's first frame as the retry
	// field, in milliseconds, so that browsers wait that long before they
	// reconnect after the stream ends. Zero leaves the browser's default,
	// about three seconds.
	Retry time.Duration
	// Logger receives the errors that end a stream after it starts, and
	// those that fail it with a 5xx status before it starts when onError is
	// nil. Nil uses slog.Default.
	Logger   *slog.Logger
	mu       sync.Mutex
	active   map[*subscription]struct{}
	draining bool
	done     chan struct{}
}
type subscription struct{ cancel context.CancelFunc }

// Emitter sends a UTF-8 event with an optional event ID. It is a type alias,
// so the same function type can be named by packages that do not import sse.
type Emitter = func(id string, data []byte) error

// Event is one event for [Server.ServeEvents].
type Event struct {
	// ID is the event ID, which a reconnecting browser sends back in
	// Last-Event-ID. Empty omits it.
	ID string
	// Type is the event type, the event field, which browsers dispatch to
	// listeners added with addEventListener(Type). Empty omits it, so
	// browsers dispatch a "message" event.
	Type string
	// Data is the UTF-8 payload. Each line becomes one data field.
	Data []byte
}

// EventEmitter sends one [Event]. Like [Emitter], it is a type alias.
type EventEmitter = func(Event) error

// Serve runs one GET subscription. The callback sends complete UTF-8 events
// serially and must honor cancellation. An empty ID omits the event ID. The
// callback must finish using send before returning. An idle stream starts
// with a comment after InitialResponseDelay, then receives periodic comments
// while idle. An error before the response starts, including the 503 for a
// subscription that arrives during Shutdown, is passed to onError; nil writes
// RFC 9457 problem details. Rejections have an HTTPStatus() int method. With
// a nil onError, an error with such a method that returns a 4xx or 5xx status
// responds with that status, a subscription canceled by Shutdown or by the
// client with 503, and any other error with 500, which is logged. Once
// streaming starts, errors end the response.
// The request context carries outgoing metadata.
func (s *Server) Serve(w http.ResponseWriter, r *http.Request, run func(context.Context, Emitter) error, onError func(http.ResponseWriter, *http.Request, error)) {
	s.ServeEvents(w, r, func(ctx context.Context, emit EventEmitter) error {
		return run(ctx, func(id string, data []byte) error { return emit(Event{ID: id, Data: data}) })
	}, onError)
}

// ServeEvents is like [Server.Serve] with events that may also have a type,
// such as a final "done" or "error" event after which the page calls
// EventSource.close instead of letting the browser reconnect. The event ID
// and type must be valid UTF-8 without NUL, CR or LF.
func (s *Server) ServeEvents(w http.ResponseWriter, r *http.Request, run func(context.Context, EventEmitter) error, onError func(http.ResponseWriter, *http.Request, error)) {
	ctx, cancel := context.WithCancel(r.Context())
	sub := &subscription{cancel}
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		cancel()
		if onError != nil {
			onError(w, r, statusError(http.StatusServiceUnavailable))
			return
		}
		writeProblem(w, http.StatusServiceUnavailable, "UNAVAILABLE")
		return
	}
	if s.active == nil {
		s.active = make(map[*subscription]struct{})
	}
	s.active[sub] = struct{}{}
	s.mu.Unlock()
	defer func() {
		cancel()
		s.mu.Lock()
		delete(s.active, sub)
		if s.draining && len(s.active) == 0 {
			close(s.done)
		}
		s.mu.Unlock()
	}()

	committed := false
	var lastWrite time.Time
	var writerMu sync.Mutex
	var frame []byte // guarded by writerMu, reused for every event
	controller := http.NewResponseController(w)
	timeout := s.WriteTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	initialDelay := s.InitialResponseDelay
	if initialDelay == 0 {
		initialDelay = 250 * time.Millisecond
	}
	heartbeat := s.HeartbeatInterval
	if heartbeat == 0 {
		heartbeat = 15 * time.Second
	}

	var timer *time.Timer
	switch {
	case initialDelay > 0:
		timer = time.NewTimer(initialDelay)
	case heartbeat > 0:
		// The first successful event starts the heartbeat timer.
		timer = time.NewTimer(0)
		timer.Stop()
	}
	if timer != nil {
		defer timer.Stop()
	}

	// Only one writer may set deadlines and flush at a time.
	writeFrame := func(frame []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// A writer without deadlines, such as httptest.ResponseRecorder or a
		// wrapper without Unwrap, still streams, with no time limit per frame.
		if err := controller.SetWriteDeadline(time.Now().Add(timeout)); err == nil {
			defer controller.SetWriteDeadline(time.Time{})
		} else if !errors.Is(err, http.ErrNotSupported) {
			return err
		}
		if !committed {
			headers(w)
			committed = true
			if s.Retry > 0 {
				// A retry field on its own dispatches no event.
				retry := max(s.Retry.Milliseconds(), 1)
				if _, err := w.Write(strconv.AppendInt([]byte("retry: "), retry, 10)); err != nil {
					return err
				}
				if _, err := io.WriteString(w, "\n\n"); err != nil {
					return err
				}
			}
		}
		if _, err := w.Write(frame); err != nil {
			return err
		}
		if err := controller.Flush(); err != nil {
			return err
		}
		if heartbeat > 0 {
			lastWrite = time.Now()
			timer.Reset(heartbeat)
		} else if timer != nil {
			timer.Stop()
		}
		return nil
	}
	send := func(e Event) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !utf8.Valid(e.Data) || !validField(e.ID) {
			return errors.New("sse: invalid event ID or UTF-8 data")
		}
		if !validField(e.Type) {
			return errors.New("sse: invalid event type")
		}
		writerMu.Lock()
		defer writerMu.Unlock()
		frame = appendEvent(frame[:0], e)
		err := writeFrame(frame)
		if cap(frame) > maxRetainedFrame {
			frame = nil // do not hold on to one unusually large event
		}
		return err
	}

	var commentErr error
	err := func() error {
		if timer == nil {
			return run(ctx, send)
		}
		stop, done := make(chan struct{}), make(chan struct{})
		go func() {
			defer close(done)
			for {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				case <-timer.C:
				}

				writerMu.Lock()
				if ctx.Err() == nil {
					switch {
					case !committed && initialDelay > 0:
						commentErr = writeFrame([]byte(": connected\n\n"))
					case !lastWrite.IsZero() && time.Since(lastWrite) >= heartbeat:
						// An event may have reset the timer while we waited for the lock.
						commentErr = writeFrame([]byte(":\n\n"))
					}
				}
				writerMu.Unlock()
				if commentErr != nil {
					cancel()
					return
				}
			}
		}()
		defer func() {
			close(stop)
			<-done
		}()
		return run(ctx, send)
	}()
	if commentErr != nil {
		err = commentErr
	}
	logger := s.Logger
	if logger == nil {
		logger = slog.Default()
	}
	if committed {
		if err != nil && (commentErr != nil || ctx.Err() == nil) {
			logger.ErrorContext(ctx, "SSE subscription ended", "error", err)
		}
		// Each frame cleared its write deadline. Bound the writes net/http
		// makes after Serve returns, such as the final chunk, so that a peer
		// that stopped reading cannot hold the connection.
		_ = controller.SetWriteDeadline(time.Now().Add(timeout))
		return
	}
	if err == nil {
		headers(w)
		w.WriteHeader(http.StatusOK)
		return
	}
	if onError != nil {
		onError(w, r, err)
		return
	}
	if coded, ok := errors.AsType[interface {
		error
		HTTPStatus() int
	}](err); ok {
		if status := coded.HTTPStatus(); status >= 400 && status < 600 {
			if status >= 500 {
				logger.ErrorContext(ctx, "SSE subscription failed", "error", err, "status", status)
			}
			writeProblem(w, status, problemCode(status))
			return
		}
	}
	if ctx.Err() != nil {
		// Shutdown or the client canceled the subscription before it started.
		writeProblem(w, http.StatusServiceUnavailable, "UNAVAILABLE")
		return
	}
	logger.ErrorContext(ctx, "SSE subscription failed", "error", err, "status", http.StatusInternalServerError)
	writeProblem(w, http.StatusInternalServerError, "INTERNAL")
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

// statusError is a rejection with an HTTP status.
type statusError int

func (e statusError) Error() string   { return http.StatusText(int(e)) }
func (e statusError) HTTPStatus() int { return int(e) }

// writeProblem writes an RFC 9457 problem in the format the trans gateway
// uses for its own errors.
func writeProblem(w http.ResponseWriter, status int, code string) {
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
	}{title, status, text, code})
	_, _ = io.WriteString(w, "\n")
}

// maxRetainedFrame is the largest frame buffer kept for the next event.
const maxRetainedFrame = 64 << 10

// validField reports whether s may be the value of a one-line field.
func validField(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsAny(s, "\x00\r\n")
}

// appendEvent appends one event frame: optional id and event lines, a data
// line per line of data, and a blank line.
func appendEvent(b []byte, e Event) []byte {
	if e.ID != "" {
		b = append(b, "id: "...)
		b = append(b, e.ID...)
		b = append(b, '\n')
	}
	if e.Type != "" {
		b = append(b, "event: "...)
		b = append(b, e.Type...)
		b = append(b, '\n')
	}
	data := e.Data
	for {
		line, rest, more := splitLine(data)
		b = append(b, "data: "...)
		b = append(b, line...)
		b = append(b, '\n')
		if !more {
			break
		}
		data = rest
	}
	return append(b, '\n')
}

// headers sets the stream's response headers. X-Accel-Buffering stops nginx
// from buffering the events, as it does for proxied responses by default.
func headers(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
}

func splitLine(data []byte) (line, rest []byte, more bool) {
	end := bytes.IndexAny(data, "\r\n")
	if end < 0 {
		return data, nil, false
	}
	next := end + 1
	if data[end] == '\r' && next < len(data) && data[next] == '\n' {
		next++
	}
	return data[:end], data[next:], true
}

// Drain stops accepting new subscriptions and cancels active ones.
func (s *Server) Drain() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining {
		return
	}
	s.draining = true
	s.done = make(chan struct{})
	if len(s.active) == 0 {
		close(s.done)
	}
	for sub := range s.active {
		sub.cancel()
	}
}

// Shutdown drains the server and waits for handlers to exit until ctx expires.
// It can be called multiple times, including after a previous timeout.
func (s *Server) Shutdown(ctx context.Context) error {
	s.Drain()
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
