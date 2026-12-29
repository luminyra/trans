package ws

import (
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

// Error returns the close frame as one line, such as "websocket: close 1000: bye".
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

// aheadSize is the size of the field in each Conn that receives the first
// read of a frame header. A small message arrives in it with one read, and
// an idle connection waits on it instead of a pooled buffer.
const aheadSize = 128

// readBufSize is the size of the pooled buffers that receive the rest of a
// frame. A frame needing at least this many more bytes is read directly
// into the message.
const readBufSize = 4 << 10

// writeBufSize is the size of the pooled buffers that frames are assembled
// in. It holds a frame header and copyLimit bytes of payload, with room
// for several small messages of a batch.
const writeBufSize = 8 << 10

// The pools hold buffers only while a frame is being read or written, so an
// idle connection holds none.
var (
	readBufs = sync.Pool{New: func() any {
		b := make([]byte, readBufSize)
		return &b
	}}
	writeBufs = sync.Pool{New: func() any {
		return &writeBuf{b: make([]byte, 0, writeBufSize)}
	}}
)

// writeBuf is a pooled frame buffer with the vector of a gathered write.
type writeBuf struct {
	b    []byte
	vecs net.Buffers
}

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
	client bool // masks what it sends and rejects masked frames
	// autoReply answers a close frame and fails the connection with a close
	// frame before a read error returns: always for a client, and for a
	// server Conn from Server.Upgrade.
	autoReply bool
	// onClose runs once when the connection closes.
	onClose     func()
	limit       int64
	writeLimit  int64
	subprotocol string

	// Reader state, owned by the goroutine in ReadMessage.
	readErr error
	// unread holds bytes received beyond what the reader has consumed: in
	// ahead, in rbuf, or left over from the handshake. It is nil when empty.
	unread  []byte
	rbuf    *[]byte // pooled buffer under unread, or nil
	ahead   [aheadSize]byte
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
	closeSent bool  // guarded by wlock
	writeErr  error // guarded by wlock

	closed    chan struct{}
	closeOnce sync.Once
}

// newConn returns a Conn on conn. The reader consumes buffered, bytes that
// arrived with the handshake, before reading from conn; newConn keeps the
// slice.
func newConn(conn net.Conn, buffered []byte, client bool, limit int64, subprotocol string) *Conn {
	if len(buffered) == 0 {
		buffered = nil
	}
	return &Conn{
		conn: conn, unread: buffered, client: client, autoReply: client, limit: limit, writeLimit: limit, subprotocol: subprotocol,
		controlTimeout: time.Second,
		wlock:          make(chan struct{}, 1),
		closed:         make(chan struct{}),
	}
}

// Subprotocol returns the subprotocol the server selected, or "".
func (c *Conn) Subprotocol() string { return c.subprotocol }

// RemoteAddr returns the address of the peer.
func (c *Conn) RemoteAddr() net.Addr { return c.conn.RemoteAddr() }

// LocalAddr returns the local address of the connection.
func (c *Conn) LocalAddr() net.Addr { return c.conn.LocalAddr() }

// SetReadDeadline sets the deadline for ReadMessage. A read that times out
// leaves the connection unusable, as a partial frame may have been read.
func (c *Conn) SetReadDeadline(t time.Time) error { return c.conn.SetReadDeadline(t) }

// SetWriteDeadline sets the deadline for WriteMessage, WriteMessages and
// WriteClose.
// A zero value restores the server timeout on Upgrade connections and
// leaves client writes unbounded. An earlier explicit deadline wins.
func (c *Conn) SetWriteDeadline(t time.Time) error {
	var nanos int64
	if !t.IsZero() {
		nanos = t.UnixNano()
	}
	c.writeDeadline.Store(nanos)
	return nil
}

func (c *Conn) deadline() time.Time {
	var d time.Time
	if nanos := c.writeDeadline.Load(); nanos != 0 {
		d = time.Unix(0, nanos)
	}
	if c.upgraded() {
		limit := time.Now().Add(c.controlTimeout)
		if d.IsZero() || limit.Before(d) {
			return limit
		}
	}
	return d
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

func (c *Conn) upgraded() bool { return !c.client && c.autoReply }

// WriteMessage sends one message as a single frame. It does not check that
// a text message is valid UTF-8.
func (c *Conn) WriteMessage(kind MessageType, data []byte) error {
	if kind != Text && kind != Binary {
		return fmt.Errorf("websocket: invalid message type %d", kind)
	}
	if c.upgraded() && int64(len(data)) > c.writeLimit {
		return errMessageTooBig
	}
	return c.writeFrame(byte(kind), data, c.deadline())
}

// WriteMessages sends messages of one kind, each as a single frame, with
// as few writes to the network as it can: one system call for a batch whose
// frames fit in its buffers, which hold at least 8 KiB. Larger server
// payloads go out in the same writev call without being copied. The frames
// follow each other with no frame of another writer between them; the write
// deadline applies to the whole batch. On an error some of the messages may
// have been sent, and the connection is unusable for writing, as after a
// failed WriteMessage. An empty batch sends nothing.
func (c *Conn) WriteMessages(kind MessageType, messages [][]byte) error {
	if kind != Text && kind != Binary {
		return fmt.Errorf("websocket: invalid message type %d", kind)
	}
	if c.upgraded() {
		for _, m := range messages {
			if int64(len(m)) > c.writeLimit {
				return errMessageTooBig
			}
		}
	}
	if len(messages) == 0 {
		return nil
	}
	return c.withWriteLock(false, c.deadline(), func() error {
		return c.writeBatchLocked(byte(kind), messages)
	})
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
	return c.withWriteLock(op == opClose, deadline, func() error {
		return c.writeLocked(op, payload)
	})
}

// withWriteLock runs write under the write lock with the write deadline set,
// unless an earlier write failed or sent a close frame. closing records that
// write sends a close frame.
func (c *Conn) withWriteLock(closing bool, deadline time.Time, write func() error) error {
	if err := c.lock(deadline); err != nil {
		return err
	}
	return c.writeAndUnlock(closing, deadline, write)
}

func (c *Conn) writeAndUnlock(closing bool, deadline time.Time, write func() error) error {
	defer func() { <-c.wlock }()
	switch {
	case c.writeErr != nil:
		return c.writeErr
	case c.closeSent:
		return errCloseSent
	}
	err := c.conn.SetWriteDeadline(deadline)
	if err == nil {
		err = write()
	}
	if err != nil {
		c.writeErr = err
		return err
	}
	c.closeSent = closing
	return nil
}

// appendFrame appends a final frame with payload to b: the whole frame for
// a client, which masks the payload, and for a server payload of at most
// copyLimit bytes; otherwise only the header, and it reports false.
func (c *Conn) appendFrame(b []byte, op byte, payload []byte) ([]byte, bool) {
	b = append(b, 0x80|op)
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
		return b, true
	}
	if len(payload) <= copyLimit {
		return append(b, payload...), true
	}
	return b, false
}

// writeLocked writes one frame with a single write or writev call, from a
// pooled buffer.
func (c *Conn) writeLocked(op byte, payload []byte) error {
	w := writeBufs.Get().(*writeBuf)
	defer writeBufs.Put(w)
	b, whole := c.appendFrame(w.b[:0], op, payload)
	if whole {
		_, err := c.conn.Write(b)
		return err
	}
	w.vecs = append(w.vecs[:0], b, payload)
	return w.writeVecs(c.conn)
}

// writeBatchLocked writes frames for messages. Frames are assembled in the
// pooled buffer; a server payload larger than copyLimit goes out as its own
// element of a writev call, and a batch larger than the buffer continues in
// buffers allocated for this call.
func (c *Conn) writeBatchLocked(op byte, messages [][]byte) error {
	w := writeBufs.Get().(*writeBuf)
	defer writeBufs.Put(w)
	b, vecs := w.b[:0], w.vecs[:0]
	start := 0 // of the frames in b not yet in vecs
	for _, payload := range messages {
		if room := cap(b) - len(b); room < 14+len(payload) && (c.client || len(payload) <= copyLimit || room < 14) {
			// Continue in a new buffer, leaving b's frames in place.
			if len(b) > start {
				vecs = append(vecs, b[start:])
			}
			size := writeBufSize
			if c.client || len(payload) <= copyLimit {
				size = max(size, 14+len(payload))
			}
			b, start = make([]byte, 0, size), 0
		}
		var whole bool
		b, whole = c.appendFrame(b, op, payload)
		if !whole {
			vecs = append(vecs, b[start:], payload)
			start = len(b)
		}
	}
	if len(vecs) == 0 {
		_, err := c.conn.Write(b)
		return err
	}
	if len(b) > start {
		vecs = append(vecs, b[start:])
	}
	w.vecs = vecs
	return w.writeVecs(c.conn)
}

// writeVecs writes w.vecs and then drops their references.
func (w *writeBuf) writeVecs(conn net.Conn) error {
	buffers := w.vecs
	_, err := buffers.WriteTo(conn)
	clear(w.vecs)
	w.vecs = w.vecs[:0]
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
		c.unread = nil
		c.releaseReadBuf()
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
	if err := c.read(b, true); err != nil {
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
		if err := c.readHeaderFull(ext); err != nil {
			return h, err
		}
		h.length = int64(binary.BigEndian.Uint16(ext))
		if h.length <= maxControlPayload {
			return h, protocolError("payload length not minimally encoded")
		}
	case 127:
		ext := c.header[2:10]
		if err := c.readHeaderFull(ext); err != nil {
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
		if err := c.readHeaderFull(h.key[:]); err != nil {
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

// readFull reads inside a frame payload, where the end of input is
// unexpected.
func (c *Conn) readFull(b []byte) error { return unexpectedEOF(c.read(b, false)) }

// readHeaderFull reads inside a frame header, where the end of input is
// unexpected.
func (c *Conn) readHeaderFull(b []byte) error { return unexpectedEOF(c.read(b, true)) }

func unexpectedEOF(err error) error {
	if err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// read fills b as io.ReadFull does: first from the bytes read ahead, then
// from the connection. A header read waits in c.ahead, so an idle
// connection holds no pooled buffer; a payload read borrows one from the
// pool, or reads directly into b when b needs at least readBufSize more
// bytes. Bytes read beyond b stay in c.unread, and a pooled buffer goes
// back to the pool once they are consumed.
func (c *Conn) read(b []byte, header bool) error {
	n := copy(b, c.unread)
	c.consume(n)
	if n == len(b) {
		return nil
	}
	rest := b[n:]
	if len(rest) >= readBufSize {
		m, err := io.ReadFull(c.conn, rest)
		return readErr(n+m, err)
	}
	// c.unread is empty here: it was copied into b.
	buf := c.ahead[:]
	if !header || len(rest) > len(buf) {
		c.rbuf = readBufs.Get().(*[]byte)
		buf = *c.rbuf
	}
	m, err := io.ReadAtLeast(c.conn, buf, len(rest))
	k := copy(rest, buf[:m])
	if err != nil {
		c.releaseReadBuf()
		return readErr(n+m, err)
	}
	if m > k {
		c.unread = buf[k:m]
	} else {
		c.releaseReadBuf()
	}
	return nil
}

// readErr returns the error of io.ReadFull after n bytes in total.
func readErr(n int, err error) error {
	if n > 0 && err == io.EOF {
		return io.ErrUnexpectedEOF
	}
	return err
}

// consume drops the first n bytes of c.unread.
func (c *Conn) consume(n int) {
	if n == 0 && c.unread != nil {
		return
	}
	c.unread = c.unread[n:]
	if len(c.unread) == 0 {
		c.unread = nil
		c.releaseReadBuf()
	}
}

func (c *Conn) releaseReadBuf() {
	if c.rbuf != nil {
		readBufs.Put(c.rbuf)
		c.rbuf = nil
	}
}

func (c *Conn) answerPing(payload []byte) error {
	if c.onPing != nil && !c.onPing(payload) {
		return nil
	}
	deadline := time.Now().Add(c.controlTimeout)
	if err := c.lock(deadline); err != nil {
		// A busy writer sent no bytes. Skip this pong, preserving the reader.
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return nil
		}
		return err
	}
	err := c.writeAndUnlock(false, deadline, func() error { return c.writeLocked(opPong, payload) })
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
