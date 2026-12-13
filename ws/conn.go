package ws

import (
	"bufio"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// MessageType is the type of a WebSocket data message.
type MessageType int

// Data message types.
const (
	Text   MessageType = 1
	Binary MessageType = 2
)

// Close codes from RFC 6455 section 7.4.1 that the server sends.
const (
	CloseNormal          = 1000
	CloseGoingAway       = 1001
	CloseProtocolError   = 1002
	CloseUnsupportedData = 1003
	CloseInvalidPayload  = 1007
	ClosePolicyViolation = 1008
	CloseMessageTooBig   = 1009
	CloseInternalError   = 1011
	CloseTryAgainLater   = 1013
)

// closeNoStatus is the code a CloseError reports for a close frame without
// a status code. It is never sent.
const closeNoStatus = 1005

// CloseError is a close frame received from the peer.
type CloseError struct {
	// Code is the status code, or 1005 when the frame carried none.
	Code int
	// Reason is the optional UTF-8 text that followed the code.
	Reason string
}

func (e *CloseError) Error() string {
	if e.Reason == "" {
		return fmt.Sprintf("websocket: close %d", e.Code)
	}
	return fmt.Sprintf("websocket: close %d: %s", e.Code, e.Reason)
}

// Frame opcodes.
const (
	opContinuation = 0
	opText         = 1
	opBinary       = 2
	opClose        = 8
	opPing         = 9
	opPong         = 10
)

// maxControlPayload is the largest payload a control frame may carry.
const maxControlPayload = 125

// copyLimit is the largest unmasked payload the writer copies next to the
// frame header. Larger payloads go out with writev instead of a copy.
const copyLimit = 4 << 10

// readChunk bounds each allocation step for a large frame, so that a peer
// cannot reserve MaxMessageBytes by declaring a length it never sends.
const readChunk = 64 << 10

var (
	errInvalidText   = errors.New("websocket: invalid UTF-8 in text")
	errMessageTooBig = errors.New("websocket: message too big")
	errCloseSent     = errors.New("websocket: close frame already sent")
)

// protocolError is a frame that violates RFC 6455. It fails the connection
// with close code 1002.
type protocolError string

func (e protocolError) Error() string { return "websocket: protocol error: " + string(e) }

// Conn is a WebSocket connection. One goroutine may call ReadMessage at a
// time; the write methods may be called concurrently with each other and
// with ReadMessage, and send whole frames one after another.
//
// ReadMessage answers pings. A client Conn, and a server Conn from
// [Server.Upgrade], also answer a close frame with the same code and,
// before returning a protocol error, send the matching close code (1002,
// 1007 or 1009).
type Conn struct {
	conn   net.Conn
	r      *bufio.Reader
	client bool // masks what it sends and rejects masked frames
	// autoReply answers a close frame and fails the connection with a close
	// frame before a read error returns: always for a client, and for a
	// server Conn from Server.Upgrade.
	autoReply bool
	// onClose runs once when the connection closes.
	onClose     func()
	limit       int64
	subprotocol string

	// Reader state, owned by the goroutine in ReadMessage.
	readErr error
	header  [14]byte
	control [maxControlPayload]byte
	// onPing handles a ping payload and reports whether to answer it.
	onPing func([]byte) bool
	// onPong runs on the reading goroutine for every pong.
	onPong func()

	// controlTimeout bounds automatic pong and close replies.
	controlTimeout time.Duration
	writeDeadline  atomic.Int64 // Unix nanoseconds; zero for none

	// wlock serializes frames. A channel lets a waiting writer give up at
	// its deadline instead of waiting behind a slow message.
	wlock     chan struct{}
	wbuf      []byte // guarded by wlock
	closeSent bool   // guarded by wlock
	writeErr  error  // guarded by wlock

	closed    chan struct{}
	closeOnce sync.Once
}

func newConn(conn net.Conn, r *bufio.Reader, client bool, limit int64, subprotocol string) *Conn {
	if r == nil {
		r = bufio.NewReader(conn)
	}
	return &Conn{
		conn: conn, r: r, client: client, autoReply: client, limit: limit, subprotocol: subprotocol,
		controlTimeout: time.Second,
		wlock:          make(chan struct{}, 1),
		closed:         make(chan struct{}),
	}
}

// Subprotocol returns the subprotocol the server selected, or "".
func (c *Conn) Subprotocol() string { return c.subprotocol }

// SetReadDeadline sets the deadline for ReadMessage. A read that times out
// leaves the connection unusable, as a partial frame may have been read.
func (c *Conn) SetReadDeadline(t time.Time) error { return c.conn.SetReadDeadline(t) }

// SetWriteDeadline sets the deadline for WriteMessage and WriteClose.
// A zero value means no deadline.
func (c *Conn) SetWriteDeadline(t time.Time) error {
	var nanos int64
	if !t.IsZero() {
		nanos = t.UnixNano()
	}
	c.writeDeadline.Store(nanos)
	return nil
}

func (c *Conn) deadline() time.Time {
	if nanos := c.writeDeadline.Load(); nanos != 0 {
		return time.Unix(0, nanos)
	}
	return time.Time{}
}

// Close closes the network connection without a closing handshake. Use
// WriteClose first for a clean close.
func (c *Conn) Close() error {
	err := net.ErrClosed
	c.closeOnce.Do(func() {
		close(c.closed)
		err = c.conn.Close()
		if c.onClose != nil {
			c.onClose()
		}
	})
	return err
}

// WriteMessage sends one message as a single frame. It does not check that
// a text message is valid UTF-8.
func (c *Conn) WriteMessage(kind MessageType, data []byte) error {
	if kind != Text && kind != Binary {
		return fmt.Errorf("websocket: invalid message type %d", kind)
	}
	return c.writeFrame(byte(kind), data, c.deadline())
}

// WriteClose starts the closing handshake. Keep calling ReadMessage until it
// returns the peer's *CloseError, then call Close. The code must be one a
// peer may send, and the reason at most 123 bytes of UTF-8.
func (c *Conn) WriteClose(code int, reason string) error {
	if code == closeNoStatus || !validCloseCode(code) {
		return fmt.Errorf("websocket: invalid close code %d", code)
	}
	if len(reason) > maxControlPayload-2 || !utf8.ValidString(reason) {
		return errors.New("websocket: close reason must be at most 123 bytes of UTF-8")
	}
	return c.writeClose(code, reason, c.deadline())
}

// writeClose sends a close frame. Code 1005 sends one without a status code.
func (c *Conn) writeClose(code int, reason string, deadline time.Time) error {
	var payload []byte
	if code != closeNoStatus {
		payload = binary.BigEndian.AppendUint16(make([]byte, 0, 2+len(reason)), uint16(code))
		payload = append(payload, reason...)
	}
	return c.writeFrame(opClose, payload, deadline)
}

// lock acquires the write lock, giving up at deadline or when the connection closes.
func (c *Conn) lock(deadline time.Time) error {
	select {
	case c.wlock <- struct{}{}:
		return nil
	default:
	}
	var expired <-chan time.Time
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		expired = timer.C
	}
	select {
	case c.wlock <- struct{}{}:
		return nil
	case <-c.closed:
		return net.ErrClosed
	case <-expired:
		return os.ErrDeadlineExceeded
	}
}

// writeFrame sends one final frame. After a close frame, it refuses others.
// A failed write leaves the connection unusable for writing.
func (c *Conn) writeFrame(op byte, payload []byte, deadline time.Time) error {
	if err := c.lock(deadline); err != nil {
		return err
	}
	defer func() { <-c.wlock }()
	switch {
	case c.writeErr != nil:
		return c.writeErr
	case c.closeSent:
		return errCloseSent
	}
	err := c.conn.SetWriteDeadline(deadline)
	if err == nil {
		err = c.writeLocked(op, payload)
	}
	if err != nil {
		c.writeErr = err
		return err
	}
	c.closeSent = op == opClose
	return nil
}

func (c *Conn) writeLocked(op byte, payload []byte) error {
	if c.wbuf == nil {
		c.wbuf = make([]byte, 0, 14+copyLimit)
	}
	b := append(c.wbuf[:0], 0x80|op)
	var maskBit byte
	if c.client {
		maskBit = 0x80
	}
	switch n := len(payload); {
	case n <= maxControlPayload:
		b = append(b, maskBit|byte(n))
	case n <= 0xffff:
		b = append(b, maskBit|126, byte(n>>8), byte(n))
	default:
		b = append(b, maskBit|127)
		b = binary.BigEndian.AppendUint64(b, uint64(n))
	}
	if c.client {
		var key [4]byte
		_, _ = rand.Read(key[:]) // never fails since Go 1.24
		b = append(b, key[:]...)
		start := len(b)
		b = append(b, payload...)
		mask(key, 0, b[start:])
		_, err := c.conn.Write(b)
		if cap(b) <= 14+copyLimit {
			c.wbuf = b
		}
		return err
	}
	if len(payload) <= copyLimit {
		b = append(b, payload...)
		_, err := c.conn.Write(b)
		return err
	}
	buffers := net.Buffers{b, payload}
	_, err := buffers.WriteTo(c.conn)
	return err
}

// ReadMessage returns the next data message. The returned slice belongs to
// the caller. A close frame from the peer returns a *CloseError. Any error
// is permanent.
func (c *Conn) ReadMessage() (MessageType, []byte, error) {
	if c.readErr != nil {
		return 0, nil, c.readErr
	}
	kind, data, err := c.readMessage()
	if err != nil {
		c.readErr = err
		if code := failCode(err); c.autoReply && code != 0 {
			_ = c.writeClose(code, "", time.Now().Add(c.controlTimeout))
		}
	}
	return kind, data, err
}

// failCode returns the close code that a read error fails the connection
// with, or zero when the error is not about the peer's frames.
func failCode(err error) int {
	switch {
	case errors.As(err, new(protocolError)):
		return CloseProtocolError
	case errors.Is(err, errInvalidText):
		return CloseInvalidPayload
	case errors.Is(err, errMessageTooBig):
		return CloseMessageTooBig
	}
	return 0
}

type frameHeader struct {
	fin    bool
	op     byte
	masked bool
	key    [4]byte
	length int64
}

func (c *Conn) readMessage() (MessageType, []byte, error) {
	var (
		kind    MessageType
		msg     []byte
		started bool
		checked int // length of the text prefix known to be valid UTF-8
	)
	for {
		h, err := c.readHeader()
		if err != nil {
			return 0, nil, err
		}
		if h.op >= opClose {
			payload := c.control[:h.length]
			if err := c.readFull(payload); err != nil {
				return 0, nil, err
			}
			if h.masked {
				mask(h.key, 0, payload)
			}
			switch h.op {
			case opPing:
				if err := c.answerPing(payload); err != nil {
					return 0, nil, err
				}
			case opPong:
				if c.onPong != nil {
					c.onPong()
				}
			default:
				return 0, nil, c.receiveClose(payload)
			}
			continue
		}
		switch {
		case h.op == opContinuation && !started:
			return 0, nil, protocolError("continuation frame without a message")
		case h.op != opContinuation && started:
			return 0, nil, protocolError("new message before the previous one ended")
		case h.op != opContinuation:
			started, kind = true, MessageType(h.op)
		}
		if h.length > c.limit-int64(len(msg)) {
			return 0, nil, errMessageTooBig
		}
		if msg, err = c.readPayload(msg, h); err != nil {
			return 0, nil, err
		}
		if kind == Text {
			var ok bool
			if checked, ok = validText(msg, checked, h.fin); !ok {
				return 0, nil, errInvalidText
			}
		}
		if h.fin {
			if msg == nil {
				msg = []byte{}
			}
			return kind, msg, nil
		}
	}
}

func (c *Conn) readHeader() (frameHeader, error) {
	var h frameHeader
	b := c.header[:2]
	if _, err := io.ReadFull(c.r, b); err != nil {
		return h, err
	}
	if b[0]&0x70 != 0 {
		return h, protocolError("reserved bits set without an extension")
	}
	h.fin, h.op = b[0]&0x80 != 0, b[0]&0x0f
	h.masked, h.length = b[1]&0x80 != 0, int64(b[1]&0x7f)
	switch h.op {
	case opContinuation, opText, opBinary:
	case opClose, opPing, opPong:
		if !h.fin {
			return h, protocolError("fragmented control frame")
		}
		// A control frame states its length in the first byte (RFC 6455
		// section 5.5), so the extended lengths are not allowed.
		if h.length > maxControlPayload {
			return h, protocolError("control frame longer than 125 bytes")
		}
	default:
		return h, protocolError(fmt.Sprintf("unknown opcode %d", h.op))
	}
	// RFC 6455 section 5.2 requires the minimal number of bytes for the
	// payload length.
	switch h.length {
	case 126:
		ext := c.header[2:4]
		if err := c.readFull(ext); err != nil {
			return h, err
		}
		h.length = int64(binary.BigEndian.Uint16(ext))
		if h.length <= maxControlPayload {
			return h, protocolError("payload length not minimally encoded")
		}
	case 127:
		ext := c.header[2:10]
		if err := c.readFull(ext); err != nil {
			return h, err
		}
		n := binary.BigEndian.Uint64(ext)
		if n>>63 != 0 {
			return h, protocolError("payload length has the most significant bit set")
		}
		if n <= 0xffff {
			return h, protocolError("payload length not minimally encoded")
		}
		h.length = int64(n)
	}
	if h.masked {
		if err := c.readFull(h.key[:]); err != nil {
			return h, err
		}
	}
	switch {
	case c.client && h.masked:
		return h, protocolError("masked frame from the server")
	case !c.client && !h.masked:
		return h, protocolError("unmasked frame from the client")
	}
	return h, nil
}

// readPayload appends the payload of h to msg and unmasks it. A frame
// longer than readChunk grows msg as its bytes arrive.
func (c *Conn) readPayload(msg []byte, h frameHeader) ([]byte, error) {
	if msg == nil && h.fin && h.length <= readChunk {
		msg = make([]byte, h.length)
		if err := c.readFull(msg); err != nil {
			return nil, err
		}
		if h.masked {
			mask(h.key, 0, msg)
		}
		return msg, nil
	}
	for pos := int64(0); pos < h.length; {
		n := int(min(h.length-pos, readChunk))
		start := len(msg)
		msg = slices.Grow(msg, n)[:start+n]
		if err := c.readFull(msg[start:]); err != nil {
			return nil, err
		}
		if h.masked {
			mask(h.key, int(pos), msg[start:])
		}
		pos += int64(n)
	}
	return msg, nil
}

// readFull reads inside a frame, where the end of input is unexpected.
func (c *Conn) readFull(b []byte) error {
	_, err := io.ReadFull(c.r, b)
	if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return err
}

func (c *Conn) answerPing(payload []byte) error {
	if c.onPing != nil && !c.onPing(payload) {
		return nil
	}
	err := c.writeFrame(opPong, payload, time.Now().Add(c.controlTimeout))
	if errors.Is(err, errCloseSent) {
		return nil
	}
	return err
}

// receiveClose parses a close frame. A client, or a Conn from
// Server.Upgrade, answers it with the same code.
func (c *Conn) receiveClose(payload []byte) error {
	closed := &CloseError{Code: closeNoStatus}
	switch {
	case len(payload) == 1:
		return protocolError("close frame with a one-byte payload")
	case len(payload) >= 2:
		closed.Code = int(binary.BigEndian.Uint16(payload))
		if !validCloseCode(closed.Code) {
			return protocolError(fmt.Sprintf("invalid close code %d", closed.Code))
		}
		if !utf8.Valid(payload[2:]) {
			return errInvalidText
		}
		closed.Reason = string(payload[2:])
	}
	if c.autoReply {
		_ = c.writeClose(closed.Code, "", time.Now().Add(c.controlTimeout))
	}
	return closed
}

// validCloseCode reports whether a peer may send code in a close frame:
// a code registered with IANA for use on the wire, or one reserved for
// libraries (3000-3999) and applications (4000-4999).
func validCloseCode(code int) bool {
	switch {
	case code >= 1000 && code <= 1003, code >= 1007 && code <= 1014:
		return true
	}
	return code >= 3000 && code <= 4999
}

// validText checks the UTF-8 of b from checked on and returns the new valid
// prefix length. Before the final fragment, an incomplete character at the
// end waits for the next fragment, so invalid text fails as early as possible.
func validText(b []byte, checked int, final bool) (int, bool) {
	end := len(b)
	if !final {
		for i := 1; i < utf8.UTFMax && i <= end-checked; i++ {
			if utf8.RuneStart(b[end-i]) {
				if !utf8.FullRune(b[end-i:]) {
					end -= i
				}
				break
			}
		}
	}
	if !utf8.Valid(b[checked:end]) {
		return checked, false
	}
	return end, true
}

// mask applies the masking key to b, whose first byte sits at offset pos
// of the frame payload. Masking and unmasking are the same operation.
func mask(key [4]byte, pos int, b []byte) {
	if r := pos & 3; r != 0 {
		key = [4]byte{key[r], key[(r+1)&3], key[(r+2)&3], key[(r+3)&3]}
	}
	if len(b) >= 8 {
		k := uint64(binary.LittleEndian.Uint32(key[:]))
		k |= k << 32
		for len(b) >= 32 {
			binary.LittleEndian.PutUint64(b, binary.LittleEndian.Uint64(b)^k)
			binary.LittleEndian.PutUint64(b[8:], binary.LittleEndian.Uint64(b[8:])^k)
			binary.LittleEndian.PutUint64(b[16:], binary.LittleEndian.Uint64(b[16:])^k)
			binary.LittleEndian.PutUint64(b[24:], binary.LittleEndian.Uint64(b[24:])^k)
			b = b[32:]
		}
		for len(b) >= 8 {
			binary.LittleEndian.PutUint64(b, binary.LittleEndian.Uint64(b)^k)
			b = b[8:]
		}
	}
	for i := range b {
		b[i] ^= key[i&3]
	}
}
