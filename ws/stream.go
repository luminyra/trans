package ws

import (
	"context"
	"errors"
	"io"
	"net"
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
// session. A Send error whose code is 1007 closes the session with 1007,
// like [ErrInvalidMessage].
type CloseCoder interface {
	error
	WebSocketCloseCode() int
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
	conn.controlTimeout = s.writeTimeout()
	idle := s.idleTimeout()
	if idle > 0 {
		// Pongs arrive on the reading goroutine, which owns the deadline.
		conn.onPong = func() { conn.SetReadDeadline(time.Now().Add(idle)) }
	}
	go func() {
		defer close(readDone)
		cancel(s.read(ctx, conn, input, idle))
	}()

	var workers sync.WaitGroup
	if interval := s.pingInterval(); interval > 0 {
		workers.Go(func() { s.ping(ctx, cancel, conn, interval) })
	}
	stream, err := open(ctx)
	if err != nil {
		cancel(err)
	} else {
		binary := isBinary(stream)
		workers.Go(func() {
			// Recv still delivers the final response or status after send EOF.
			if err := forwardInput(ctx, stream, input, binary); err != nil && !errors.Is(err, io.EOF) {
				cancel(err)
			}
		})
		workers.Go(func() { cancel(s.write(ctx, conn, stream.Recv, binary)) })
	}
	<-ctx.Done()

	code, reason := closeReason(context.Cause(ctx))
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

func (s *Server) read(ctx context.Context, conn *Conn, input chan<- frame, idle time.Duration) error {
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
			return err
		}
		if ctx.Err() != nil {
			// During the close handshake, discard remaining data until the
			// peer acknowledges or the shared close deadline expires.
			continue
		}
		// Conn has checked that text is valid UTF-8.
		text := kind == Text
		empty := text && len(data) == 0 // the half-close signal
		switch {
		case halfClosed && empty:
			continue
		case halfClosed:
			return errAfterHalfClose
		}
		halfClosed = empty
		if err := enqueue(ctx, input, frame{data: data, binary: !text, end: empty}, wait); errors.Is(err, errBusy) {
			return err
		}
	}
}

func enqueue(ctx context.Context, input chan<- frame, data frame, wait time.Duration) error {
	select {
	case input <- data:
		return nil
	default:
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
	if coded, ok := errors.AsType[CloseCoder](err); ok && coded.WebSocketCloseCode() == CloseInvalidPayload {
		return CloseInvalidPayload, "invalid message"
	}
	return CloseInternalError, "stream failed"
}
