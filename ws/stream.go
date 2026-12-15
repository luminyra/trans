package ws

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"runtime/debug"
	"sync"
	"time"
	"unicode/utf8"
)

// ErrInvalidMessage is the error a Stream's Send returns for a message it
// cannot decode. The session then closes with 1007 (invalid frame payload
// data) instead of a generic 1011.
var ErrInvalidMessage = errors.New("invalid message")

var (
	errBinary         = errors.New("expected a text message")
	errText           = errors.New("expected a binary message")
	errBusy           = errors.New("upstream cannot accept more messages")
	errAfterHalfClose = errors.New("data after half-close")
	// errPeerGone ends a session whose peer closed or reset the connection
	// without a close frame, so that upstream does not mistake it for the
	// normal end of a stream (io.EOF).
	errPeerGone = errors.New("peer closed the connection without a close frame")
)

// Stream exchanges messages with the upstream and supports half-closing its
// input while the remaining responses are received.
//
// Messages are text unless the Stream also implements [BinaryStream] and
// reports true.
type Stream = interface {
	Send([]byte) error
	Recv() ([]byte, error)
	CloseSend() error
}

// BinaryStream is a [Stream] that chooses its message type. When Binary
// reports true, the session sends and receives binary messages of any
// length, including empty ones; an empty text message still half-closes it.
type BinaryStream interface {
	Stream
	Binary() bool
}

// CloseCoder is an error that names the WebSocket close code for the
// session. When open, Send or Recv returns one, the session closes with its
// code if that is 1007 (invalid payload, like [ErrInvalidMessage]), 1008
// (policy violation), 1011 (internal error), 1013 (try again later) or an
// application code from 4000 to 4999. The close frame carries a generic
// reason for the registered codes and none for application codes, unless
// the error is a [CloseReasoner]. Other codes close with 1011.
// A WebSocketServerError() bool method returning true selects error-level
// logging for an application code.
type CloseCoder interface {
	error
	WebSocketCloseCode() int
}

// CloseReasoner is a [CloseCoder] that also gives the reason of the close
// frame. The client sees the reason, so keep it free of internal details.
// A close frame has room for 123 bytes of reason, so a longer one is cut at
// the last whole UTF-8 character that fits; a reason that is not valid
// UTF-8 is replaced by the generic one. The reason is used only with a code
// that CloseCoder accepts.
type CloseReasoner interface {
	CloseCoder
	WebSocketCloseReason() string
}

// panicError is a panic in a Stream callback. It fails the session with 1011.
type panicError struct {
	value any
	stack []byte
}

func (e *panicError) Error() string { return fmt.Sprintf("websocket stream panic: %v", e.value) }

// guard runs a Stream callback and turns a panic into an error, since the
// callbacks run on goroutines that no HTTP middleware can recover.
func guard(f func() error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = &panicError{value: v, stack: debug.Stack()}
		}
	}()
	return f()
}

// isBinary reports whether stream exchanges binary messages.
func isBinary(stream Stream) bool {
	b, ok := stream.(BinaryStream)
	return ok && b.Binary()
}

// frame is one client message. end marks the half-close.
type frame struct {
	data   []byte
	binary bool
	end    bool
}

// clientClose is a close frame from the client. The session answers with
// the same code; upstream sees a cancellation.
type clientClose struct{ code int }

func (clientClose) Error() string { return context.Canceled.Error() }
func (clientClose) Unwrap() error { return context.Canceled }

func (s *Server) bridge(ctx context.Context, cancel context.CancelCauseFunc, conn *Conn, open func(context.Context) (Stream, error)) {
	// Buffer a small burst while the gRPC sender is blocked. Once full, pause
	// reads briefly to push back on the peer without delaying control frames
	// or disconnect detection indefinitely.
	input := make(chan frame, 4)
	readDone := make(chan struct{})
	// Messages that arrive while open runs wait for it without QueueWait,
	// so a client that sends right after connecting is not closed with 1013.
	opened := make(chan struct{})
	conn.controlTimeout = s.writeTimeout()
	idle := s.idleTimeout()
	if idle > 0 {
		// Pongs arrive on the reading goroutine, which owns the deadline.
		conn.onPong = func() { conn.SetReadDeadline(time.Now().Add(idle)) }
	}
	go func() {
		defer close(readDone)
		cancel(s.read(ctx, conn, input, idle, opened))
	}()

	var workers sync.WaitGroup
	if interval := s.pingInterval(); interval > 0 {
		workers.Go(func() { s.ping(ctx, cancel, conn, interval) })
	}
	var (
		stream Stream
		binary bool
	)
	err := guard(func() (err error) {
		if stream, err = open(ctx); err == nil {
			binary = isBinary(stream)
		}
		return err
	})
	close(opened)
	if err != nil {
		cancel(err)
	} else {
		workers.Go(func() {
			// Recv still delivers the final response or status after send EOF.
			if err := guard(func() error { return forwardInput(ctx, stream, input, binary) }); err != nil && !errors.Is(err, io.EOF) {
				cancel(err)
			}
		})
		workers.Go(func() { cancel(guard(func() error { return s.write(ctx, conn, stream.Recv, binary) })) })
	}
	<-ctx.Done()

	cause := context.Cause(ctx)
	code, reason := closeReason(cause)
	s.logEnd(ctx, cause, code)
	deadline := time.Now().Add(min(time.Second, s.writeTimeout()))
	// A client's close is acknowledged only now, after upstream was canceled.
	conn.writeClose(code, reason, deadline)
	// The reader may have an idle deadline of its own. Enforce the shutdown
	// deadline independently even when a peer keeps sending data instead of an ACK.
	force := time.AfterFunc(time.Until(deadline), func() { conn.Close() })
	<-readDone
	force.Stop()
	conn.Close()
	workers.Wait()
}

func forwardInput(ctx context.Context, stream Stream, input <-chan frame, binary bool) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case message := <-input:
			switch {
			case message.end:
				return stream.CloseSend()
			case message.binary && !binary:
				return errBinary
			case !message.binary && binary:
				return errText
			}
			if err := stream.Send(message.data); err != nil {
				return err
			}
		}
	}
}

// ping sends a ping frame every interval until ctx ends. A ping waits for a
// message being written, up to the write timeout.
func (s *Server) ping(ctx context.Context, cancel context.CancelCauseFunc, conn *Conn, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := conn.writeFrame(opPing, nil, time.Now().Add(s.writeTimeout())); err != nil {
				cancel(err)
				return
			}
		}
	}
}

// logEnd records a session that ended with a close code other than a normal
// or going-away close or the echo of the client's own close: as an error for
// 1011, which hides the cause from the client, and at Info level for the
// codes that blame the client.
func (s *Server) logEnd(ctx context.Context, cause error, code int) {
	if _, ok := errors.AsType[clientClose](cause); ok || code == CloseNormal || code == CloseGoingAway {
		return
	}
	level := slog.LevelInfo
	attrs := []slog.Attr{slog.Int("code", code), slog.Any("error", cause)}
	server, _ := errors.AsType[interface {
		error
		WebSocketServerError() bool
	}](cause)
	if code == CloseInternalError || server != nil && server.WebSocketServerError() {
		level = slog.LevelError
	}
	if p, ok := errors.AsType[*panicError](cause); ok {
		attrs = append(attrs, slog.String("stack", string(p.stack)))
	}
	s.logger().LogAttrs(ctx, level, "websocket session failed", attrs...)
}

func (s *Server) read(ctx context.Context, conn *Conn, input chan<- frame, idle time.Duration, opened <-chan struct{}) error {
	wait := s.QueueWait
	if wait <= 0 {
		wait = 250 * time.Millisecond
	}
	halfClosed := false
	for {
		if idle > 0 {
			conn.SetReadDeadline(time.Now().Add(idle))
		}
		kind, data, err := conn.ReadMessage()
		if closed, ok := errors.AsType[*CloseError](err); ok {
			return clientClose{code: closed.Code}
		}
		if err != nil {
			if failCode(err) != 0 {
				return err
			}
			if timeout, ok := errors.AsType[net.Error](err); ok && timeout.Timeout() {
				return err
			}
			if errors.Is(err, io.EOF) {
				return errPeerGone
			}
			return fmt.Errorf("%w: %w", errPeerGone, err)
		}
		if ctx.Err() != nil {
			// During the close handshake, discard remaining data until the
			// peer acknowledges or the shared close deadline expires.
			continue
		}
		// Conn has checked that text is valid UTF-8.
		text := kind == Text
		empty := text && len(data) == 0 && !s.NoHalfClose // the half-close signal
		switch {
		case halfClosed && empty:
			continue
		case halfClosed:
			return errAfterHalfClose
		}
		halfClosed = empty
		if err := enqueue(ctx, input, frame{data: data, binary: !text, end: empty}, wait, opened); errors.Is(err, errBusy) {
			return err
		}
	}
}

// enqueue hands a client message to the sender. A full queue waits for the
// stream to open, then at most wait.
func enqueue(ctx context.Context, input chan<- frame, data frame, wait time.Duration, opened <-chan struct{}) error {
	select {
	case input <- data:
		return nil
	default:
	}
	select {
	case input <- data:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-opened:
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case input <- data:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return errBusy
	}
}

func (s *Server) write(ctx context.Context, conn *Conn, recv func() ([]byte, error), binary bool) error {
	var kind byte = opText
	if binary {
		kind = opBinary
	}
	for ctx.Err() == nil {
		data, err := recv()
		if err != nil {
			return err
		}
		if int64(len(data)) > s.messageLimit() {
			return errMessageTooBig
		}
		if !binary && !utf8.Valid(data) {
			return errors.New("upstream returned invalid UTF-8")
		}
		if err := conn.writeFrame(kind, data, time.Now().Add(s.writeTimeout())); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func closeReason(err error) (int, string) {
	if closed, ok := errors.AsType[clientClose](err); ok {
		return closed.code, ""
	}
	switch {
	case errors.Is(err, errPeerGone):
		return CloseGoingAway, ""
	case errors.Is(err, errDraining), errors.Is(err, context.Canceled):
		return CloseGoingAway, "session ending"
	case errors.Is(err, io.EOF):
		return CloseNormal, ""
	case errors.Is(err, errBinary):
		return CloseUnsupportedData, "text required"
	case errors.Is(err, errText):
		return CloseUnsupportedData, "binary required"
	case errors.Is(err, errMessageTooBig):
		return CloseMessageTooBig, "message too large"
	case errors.Is(err, errBusy):
		return CloseTryAgainLater, "upstream busy"
	case errors.Is(err, errInvalidText), errors.Is(err, ErrInvalidMessage):
		return CloseInvalidPayload, "invalid message"
	case errors.Is(err, errAfterHalfClose):
		return ClosePolicyViolation, "data after half-close"
	case errors.As(err, new(protocolError)):
		return CloseProtocolError, "protocol error"
	}
	if timeout, ok := errors.AsType[net.Error](err); ok && timeout.Timeout() {
		return CloseGoingAway, "idle timeout"
	}
	if coded, ok := errors.AsType[CloseCoder](err); ok {
		code, reason := coded.WebSocketCloseCode(), ""
		switch {
		case code == CloseInvalidPayload:
			reason = "invalid message"
		case code == ClosePolicyViolation:
			reason = "policy violation"
		case code == CloseTryAgainLater:
			reason = "try again later"
		case code == CloseInternalError:
			reason = "stream failed"
		case code >= 4000 && code <= 4999:
		default:
			return CloseInternalError, "stream failed"
		}
		if r, ok := coded.(CloseReasoner); ok {
			if custom := r.WebSocketCloseReason(); custom != "" && utf8.ValidString(custom) {
				reason = truncateUTF8(custom, maxControlPayload-2)
			}
		}
		return code, reason
	}
	return CloseInternalError, "stream failed"
}

// truncateUTF8 cuts s to at most n bytes without splitting a character.
func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
