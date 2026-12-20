package ws

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// encode builds a frame independently of Conn.writeLocked, so the reader
// is not only tested against its own writer.
func encode(fin bool, op byte, payload []byte, key []byte) []byte {
	b0 := op
	if fin {
		b0 |= 0x80
	}
	out := []byte{b0}
	var maskBit byte
	if key != nil {
		maskBit = 0x80
	}
	switch n := len(payload); {
	case n < 126:
		out = append(out, maskBit|byte(n))
	case n < 1<<16:
		out = append(out, maskBit|126, byte(n>>8), byte(n))
	default:
		out = append(out, maskBit|127)
		out = binary.BigEndian.AppendUint64(out, uint64(n))
	}
	if key == nil {
		return append(out, payload...)
	}
	out = append(out, key...)
	for i, c := range payload {
		out = append(out, c^key[i%4])
	}
	return out
}

var testKey = []byte{0x37, 0xfa, 0x21, 0x3d}

// clientFrame is a frame as a client sends it: final and masked.
func clientFrame(op byte, payload []byte) []byte { return encode(true, op, payload, testKey) }

// decodeFrame reads one frame from r and removes its mask.
func decodeFrame(t *testing.T, r io.Reader) (fin bool, op byte, payload []byte, masked bool) {
	t.Helper()
	var h [2]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		t.Fatal(err)
	}
	n := uint64(h[1] & 0x7f)
	switch n {
	case 126:
		var ext [2]byte
		io.ReadFull(r, ext[:])
		n = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		io.ReadFull(r, ext[:])
		n = binary.BigEndian.Uint64(ext[:])
	}
	var key [4]byte
	masked = h[1]&0x80 != 0
	if masked {
		io.ReadFull(r, key[:])
	}
	payload = make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		t.Fatal(err)
	}
	if masked {
		for i := range payload {
			payload[i] ^= key[i%4]
		}
	}
	return h[0]&0x80 != 0, h[0] & 0x0f, payload, masked
}

// fakeConn reads from fixed input and records what is written.
type fakeConn struct {
	net.Conn // nil; only the methods below are used
	in       io.Reader
	out      bytes.Buffer
	closed   bool
}

func (c *fakeConn) Read(p []byte) (int, error)       { return c.in.Read(p) }
func (c *fakeConn) Write(p []byte) (int, error)      { return c.out.Write(p) }
func (c *fakeConn) Close() error                     { c.closed = true; return nil }
func (c *fakeConn) SetReadDeadline(time.Time) error  { return nil }
func (c *fakeConn) SetWriteDeadline(time.Time) error { return nil }

// reading returns a Conn that reads the given bytes.
func reading(client bool, limit int64, input ...[]byte) (*Conn, *fakeConn) {
	fc := &fakeConn{in: bytes.NewReader(bytes.Join(input, nil))}
	return newConn(fc, nil, client, limit, ""), fc
}

func TestRFCExamples(t *testing.T) {
	// RFC 6455 section 5.7.
	hello := []byte("Hello")
	for _, tc := range []struct {
		name   string
		client bool
		input  []byte
	}{
		{"unmasked", true, []byte{0x81, 0x05, 0x48, 0x65, 0x6c, 0x6c, 0x6f}},
		{"masked", false, []byte{0x81, 0x85, 0x37, 0xfa, 0x21, 0x3d, 0x7f, 0x9f, 0x4d, 0x51, 0x58}},
		{"fragmented", true, []byte{0x01, 0x03, 0x48, 0x65, 0x6c, 0x80, 0x02, 0x6c, 0x6f}},
	} {
		c, _ := reading(tc.client, 1<<20, tc.input)
		kind, data, err := c.ReadMessage()
		if err != nil || kind != Text || !bytes.Equal(data, hello) {
			t.Errorf("%s: %d %q %v", tc.name, kind, data, err)
		}
	}

	// A server writes unmasked frames with the shortest length encoding.
	for _, tc := range []struct {
		size   int
		header []byte
	}{
		{5, []byte{0x82, 0x05}},
		{256, []byte{0x82, 0x7e, 0x01, 0x00}},
		{65536, []byte{0x82, 0x7f, 0, 0, 0, 0, 0, 0x01, 0x00, 0x00}},
	} {
		c, fc := reading(false, 1<<20)
		payload := bytes.Repeat([]byte{'x'}, tc.size)
		if err := c.WriteMessage(Binary, payload); err != nil {
			t.Fatal(err)
		}
		if got := fc.out.Bytes(); !bytes.Equal(got[:len(tc.header)], tc.header) || !bytes.Equal(got[len(tc.header):], payload) {
			t.Errorf("size %d: header % x", tc.size, got[:min(len(got), 10)])
		}
	}
}

func TestRoundTrip(t *testing.T) {
	a, b := net.Pipe()
	client := newConn(a, nil, true, 1<<20, "")
	server := newConn(b, nil, false, 1<<20, "")
	defer client.Close()
	defer server.Close()
	for _, size := range []int{0, 1, 125, 126, copyLimit, copyLimit + 1, 65535, 65536, readChunk*3 + 7} {
		payload := make([]byte, size)
		for i := range payload {
			payload[i] = byte(i*7 + size)
		}
		for _, pair := range [][2]*Conn{{client, server}, {server, client}} {
			done := make(chan error, 1)
			go func() { done <- pair[0].WriteMessage(Binary, payload) }()
			kind, got, err := pair[1].ReadMessage()
			if err != nil || kind != Binary || !bytes.Equal(got, payload) {
				t.Fatalf("size %d client→server=%t: %d, %d bytes, %v", size, pair[0] == client, kind, len(got), err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestControlFrames(t *testing.T) {
	t.Run("ping between fragments", func(t *testing.T) {
		c, fc := reading(true, 1<<20,
			encode(false, opText, []byte("Hel"), nil),
			encode(true, opPing, []byte("are you there"), nil),
			encode(true, opPong, nil, nil),
			encode(true, opContinuation, []byte("lo"), nil))
		pongs := 0
		c.onPong = func() { pongs++ }
		if _, data, err := c.ReadMessage(); err != nil || string(data) != "Hello" {
			t.Fatalf("message %q, %v", data, err)
		}
		fin, op, payload, masked := decodeFrame(t, &fc.out)
		if !fin || op != opPong || string(payload) != "are you there" || !masked || pongs != 1 {
			t.Fatalf("pong %t %d %q masked=%t, pongs %d", fin, op, payload, masked, pongs)
		}
	})
	t.Run("ping after close sent", func(t *testing.T) {
		c, fc := reading(false, 1<<20, clientFrame(opPing, nil), clientFrame(opText, []byte("x")))
		if err := c.WriteClose(CloseNormal, ""); err != nil {
			t.Fatal(err)
		}
		fc.out.Reset()
		if _, data, err := c.ReadMessage(); err != nil || string(data) != "x" || fc.out.Len() != 0 {
			t.Fatalf("message %q, %v, wrote %d bytes", data, err, fc.out.Len())
		}
	})
	t.Run("server receives close", func(t *testing.T) {
		c, fc := reading(false, 1<<20, clientFrame(opClose, append([]byte{0x03, 0xe8}, "bye"...)))
		_, _, err := c.ReadMessage()
		if closed, ok := errors.AsType[*CloseError](err); !ok || closed.Code != 1000 || closed.Reason != "bye" || err.Error() != "websocket: close 1000: bye" {
			t.Fatalf("read error %v", err)
		}
		if fc.out.Len() != 0 {
			t.Fatal("server answered the close itself")
		}
	})
	t.Run("client echoes close", func(t *testing.T) {
		for _, tc := range []struct {
			payload []byte
			code    int
		}{{[]byte{0x03, 0xe9}, 1001}, {nil, closeNoStatus}} {
			c, fc := reading(true, 1<<20, encode(true, opClose, tc.payload, nil))
			_, _, err := c.ReadMessage()
			if closed, ok := errors.AsType[*CloseError](err); !ok || closed.Code != tc.code {
				t.Fatalf("read error %v", err)
			}
			if _, op, payload, _ := decodeFrame(t, &fc.out); op != opClose || !bytes.Equal(payload, tc.payload) {
				t.Fatalf("reply %d % x", op, payload)
			}
		}
		if got := (&CloseError{Code: closeNoStatus}).Error(); got != "websocket: close 1005" {
			t.Fatal(got)
		}
	})
}

func TestProtocolViolations(t *testing.T) {
	long := make([]byte, 126)
	for _, tc := range []struct {
		name   string
		client bool
		limit  int64
		input  [][]byte
		want   error // nil means any protocolError
	}{
		{"unmasked from client", false, 0, [][]byte{encode(true, opText, []byte("x"), nil)}, nil},
		{"masked from server", true, 0, [][]byte{clientFrame(opText, []byte("x"))}, nil},
		{"reserved bit", false, 0, [][]byte{{0xc1, 0x80, 0, 0, 0, 0}}, nil},
		{"unknown opcode", false, 0, [][]byte{clientFrame(3, nil)}, nil},
		{"fragmented ping", false, 0, [][]byte{encode(false, opPing, nil, testKey)}, nil},
		{"long ping", false, 0, [][]byte{clientFrame(opPing, long)}, nil},
		{"orphan continuation", false, 0, [][]byte{clientFrame(opContinuation, []byte("x"))}, nil},
		{"interleaved messages", false, 0, [][]byte{encode(false, opText, []byte("a"), testKey), clientFrame(opText, []byte("b"))}, nil},
		{"one-byte close", false, 0, [][]byte{clientFrame(opClose, []byte{3})}, nil},
		{"close 1005", false, 0, [][]byte{clientFrame(opClose, []byte{0x03, 0xed})}, nil},
		{"close 999", false, 0, [][]byte{clientFrame(opClose, []byte{0x03, 0xe7})}, nil},
		{"close 2000", false, 0, [][]byte{clientFrame(opClose, []byte{0x07, 0xd0})}, nil},
		{"16-bit length below 126", false, 0, [][]byte{{0x81, 0xfe, 0, 5, 0, 0, 0, 0, 'h', 'e', 'l', 'l', 'o'}}, nil},
		{"16-bit length 125", false, 0, [][]byte{{0x82, 0xfe, 0, 125}}, nil},
		{"64-bit length below 65536", false, 0, [][]byte{{0x81, 0xff, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 0, 'h', 'e', 'l', 'l', 'o'}}, nil},
		{"64-bit length 65535", false, 0, [][]byte{{0x82, 0xff, 0, 0, 0, 0, 0, 0, 0xff, 0xff}}, nil},
		{"ping with 16-bit length", false, 0, [][]byte{{0x89, 0xfe, 0, 3, 0, 0, 0, 0, 'a', 'b', 'c'}}, nil},
		{"close with 64-bit length", false, 0, [][]byte{{0x88, 0xff, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0x03, 0xe8}}, nil},
		{"length MSB", false, 0, [][]byte{{0x82, 0xff, 0x80, 0, 0, 0, 0, 0, 0, 0}}, nil},
		{"close reason", false, 0, [][]byte{clientFrame(opClose, []byte{0x03, 0xe8, 0xff})}, errInvalidText},
		{"text", false, 0, [][]byte{clientFrame(opText, []byte{'a', 0xff})}, errInvalidText},
		{"text fails fast", false, 0, [][]byte{encode(false, opText, []byte{0xce, 0xba, 0xff}, testKey)}, errInvalidText},
		{"too big", false, 4, [][]byte{clientFrame(opBinary, []byte("12345"))}, errMessageTooBig},
		{"too big in total", false, 4, [][]byte{encode(false, opBinary, []byte("123"), testKey), clientFrame(opContinuation, []byte("45"))}, errMessageTooBig},
		{"truncated payload", false, 0, [][]byte{clientFrame(opText, []byte("hello"))[:8]}, io.ErrUnexpectedEOF},
		{"truncated length", false, 0, [][]byte{{0x82, 0xfe, 0x01}}, io.ErrUnexpectedEOF},
		{"truncated long length", false, 0, [][]byte{{0x82, 0xff, 0x00}}, io.ErrUnexpectedEOF},
		{"truncated key", false, 0, [][]byte{{0x82, 0x81, 0x00}}, io.ErrUnexpectedEOF},
		{"truncated control", false, 0, [][]byte{{0x89, 0x85, 0, 0, 0, 0, 'x'}}, io.ErrUnexpectedEOF},
		{"truncated header", false, 0, [][]byte{{0x82}}, io.ErrUnexpectedEOF},
		{"end of input", false, 0, nil, io.EOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			limit := tc.limit
			if limit == 0 {
				limit = 1 << 20
			}
			c, _ := reading(tc.client, limit, tc.input...)
			_, _, err := c.ReadMessage()
			if tc.want == nil {
				if !errors.As(err, new(protocolError)) || failCode(err) != CloseProtocolError {
					t.Fatalf("read error %v, want a protocol error", err)
				}
			} else if !errors.Is(err, tc.want) {
				t.Fatalf("read error %v, want %v", err, tc.want)
			}
			if _, _, again := c.ReadMessage(); again != err {
				t.Fatalf("second read %v, want the same error", again)
			}
		})
	}
}

func TestClientFailsWithCloseCode(t *testing.T) {
	for _, tc := range []struct {
		input []byte
		code  int
	}{
		{[]byte{0xc1, 0x00}, CloseProtocolError},
		{encode(true, opText, []byte{0xff}, nil), CloseInvalidPayload},
		{encode(true, opBinary, []byte("12345"), nil), CloseMessageTooBig},
	} {
		c, fc := reading(true, 4, tc.input)
		if _, _, err := c.ReadMessage(); err == nil {
			t.Fatal("read succeeded")
		}
		_, op, payload, masked := decodeFrame(t, &fc.out)
		if op != opClose || !masked || int(binary.BigEndian.Uint16(payload)) != tc.code {
			t.Errorf("% x: sent %d % x", tc.input, op, payload)
		}
	}
	// Errors that are not about the frames send nothing.
	c, fc := reading(true, 4)
	if _, _, err := c.ReadMessage(); err != io.EOF || fc.out.Len() != 0 {
		t.Fatalf("read %v, wrote %d bytes", err, fc.out.Len())
	}
}

func TestFragmentedText(t *testing.T) {
	// "é€" split inside both characters.
	text := []byte("aé€")
	c, _ := reading(false, 1<<20,
		encode(false, opText, text[:2], testKey),
		encode(false, opContinuation, text[2:4], testKey),
		encode(false, opContinuation, nil, testKey),
		encode(true, opContinuation, text[4:], testKey))
	if kind, data, err := c.ReadMessage(); err != nil || kind != Text || !bytes.Equal(data, text) {
		t.Fatalf("%d %q %v", kind, data, err)
	}
	empty, _ := reading(false, 1<<20, clientFrame(opText, nil))
	if _, data, err := empty.ReadMessage(); err != nil || data == nil || len(data) != 0 {
		t.Fatalf("empty message %v %v", data, err)
	}
}

func TestValidText(t *testing.T) {
	for _, tc := range []struct {
		in      string
		checked int
		final   bool
		end     int
		ok      bool
	}{
		{"abc", 0, false, 3, true},
		{"a\xe2\x82", 0, false, 1, true}, // incomplete €
		{"a\xe2\x82", 0, true, 0, false}, // never completed
		{"\xed\xa0", 0, false, 0, false}, // surrogate prefix cannot complete
		{"\x80\x80\x80\x80", 0, false, 0, false},
		{"ab\xf0\x9f", 2, false, 2, true}, // only bytes after checked are new
		{"", 0, false, 0, true},
	} {
		end, ok := validText([]byte(tc.in), tc.checked, tc.final)
		if ok != tc.ok || ok && end != tc.end {
			t.Errorf("validText(%q, %d, %t) = %d %t", tc.in, tc.checked, tc.final, end, ok)
		}
	}
}

func TestWriteRules(t *testing.T) {
	c, fc := reading(false, 1<<20)
	if err := c.WriteMessage(MessageType(9), nil); err == nil {
		t.Error("invalid message type accepted")
	}
	for _, tc := range []struct {
		code   int
		reason string
	}{{closeNoStatus, ""}, {999, ""}, {1015, ""}, {CloseNormal, strings.Repeat("x", 124)}, {CloseNormal, "\xff"}} {
		if err := c.WriteClose(tc.code, tc.reason); err == nil {
			t.Errorf("WriteClose(%d, %d bytes) accepted", tc.code, len(tc.reason))
		}
	}
	if err := c.WriteClose(4000, "done"); err != nil {
		t.Fatal(err)
	}
	if _, op, payload, _ := decodeFrame(t, &fc.out); op != opClose || string(payload) != "\x0f\xa0done" {
		t.Fatalf("close frame %d %q", op, payload)
	}
	if err := c.WriteMessage(Text, nil); !errors.Is(err, errCloseSent) {
		t.Fatalf("write after close = %v", err)
	}
	if c.Subprotocol() != "" || c.SetReadDeadline(time.Time{}) != nil {
		t.Fatal("unexpected accessor result")
	}
	if c.Close() != nil || !fc.closed || c.Close() != net.ErrClosed {
		t.Fatal("Close is not idempotent")
	}
}

func TestWriteDeadlines(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	c := newConn(a, nil, false, 1<<20, "")
	defer c.Close()

	// No reader on the pipe: the write times out and breaks the connection.
	c.SetWriteDeadline(time.Now().Add(10 * time.Millisecond))
	err := c.WriteMessage(Text, []byte("x"))
	if timeout, ok := errors.AsType[net.Error](err); !ok || !timeout.Timeout() {
		t.Fatalf("write = %v, want a timeout", err)
	}
	c.SetWriteDeadline(time.Time{})
	if again := c.WriteMessage(Text, nil); again != err {
		t.Fatalf("second write = %v, want the first error", again)
	}

	// A writer waiting for the lock gives up at its deadline or on Close.
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		defer b.Close()
		d := newConn(a, nil, false, 1<<20, "")
		d.wlock <- struct{}{}
		if err := d.writeFrame(opPing, nil, time.Now().Add(10*time.Millisecond)); err != os.ErrDeadlineExceeded {
			t.Fatalf("locked write = %v", err)
		}
		done := make(chan error)
		go func() { done <- d.writeFrame(opPing, nil, time.Time{}) }()
		synctest.Wait() // The writer waits for the lock.
		d.Close()
		if err := <-done; err != net.ErrClosed {
			t.Fatalf("write after Close = %v", err)
		}
	})
}

func TestDeadlineErrorStopsWriter(t *testing.T) {
	c := newConn(failingDeadline{}, nil, false, 1, "")
	if err := c.WriteMessage(Text, nil); err == nil || c.WriteMessage(Text, nil) != err {
		t.Fatalf("write = %v", err)
	}
}

type failingDeadline struct{ net.Conn }

func (failingDeadline) SetWriteDeadline(time.Time) error { return errors.New("deadline unsupported") }

func TestMask(t *testing.T) {
	key := [4]byte{1, 2, 3, 4}
	for size := range 70 {
		for pos := range 4 {
			got := bytes.Repeat([]byte{0xaa}, size)
			mask(key, pos, got)
			for i, c := range got {
				if c != 0xaa^key[(pos+i)%4] {
					t.Fatalf("size %d pos %d byte %d = %x", size, pos, i, c)
				}
			}
		}
	}
}

func FuzzMask(f *testing.F) {
	f.Add([]byte("hello, world, this is longer than thirty-two bytes"), uint32(0x37fa213d), 3)
	f.Fuzz(func(t *testing.T, data []byte, k uint32, pos int) {
		pos &= 0xffff
		var key [4]byte
		binary.LittleEndian.PutUint32(key[:], k)
		got := bytes.Clone(data)
		mask(key, pos, got)
		for i := range data {
			if got[i] != data[i]^key[(pos+i)%4] {
				t.Fatalf("byte %d differs", i)
			}
		}
	})
}

// FuzzReadMessage feeds arbitrary bytes to both ends of a connection.
// Reading must never panic, and every failure must be an input error.
func FuzzReadMessage(f *testing.F) {
	f.Add([]byte{0x81, 0x85, 0x37, 0xfa, 0x21, 0x3d, 0x7f, 0x9f, 0x4d, 0x51, 0x58}, false)
	f.Add([]byte{0x01, 0x03, 0x48, 0x65, 0x6c, 0x89, 0x00, 0x80, 0x02, 0x6c, 0x6f}, true)
	f.Add([]byte{0x88, 0x02, 0x03, 0xe8}, true)
	f.Fuzz(func(t *testing.T, input []byte, client bool) {
		c, _ := reading(client, 1<<10, input)
		for {
			_, _, err := c.ReadMessage()
			if err == nil {
				continue
			}
			if _, closed := errors.AsType[*CloseError](err); !closed && failCode(err) == 0 &&
				err != io.EOF && err != io.ErrUnexpectedEOF {
				t.Fatalf("unexpected error %v", err)
			}
			return
		}
	})
}

func TestUpgradeWriteBounds(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	c := newConn(a, nil, false, 2, "")
	defer c.Close()
	c.autoReply = true
	c.controlTimeout = 20 * time.Millisecond
	time.AfterFunc(time.Second, func() { b.Close() })
	if err := c.WriteMessage(Text, []byte("big")); !errors.Is(err, errMessageTooBig) {
		t.Errorf("oversize: %v", err)
	}
	if err := c.WriteMessages(Text, [][]byte{nil, []byte("big")}); !errors.Is(err, errMessageTooBig) {
		t.Errorf("oversize batch: %v", err)
	}
	if err := c.WriteMessage(Text, nil); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("stalled write: %v", err)
	}
}
func TestBusyPongKeepsReading(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	c := newConn(a, nil, true, 32, "")
	defer c.Close()
	c.controlTimeout = 10 * time.Millisecond
	c.wlock <- struct{}{}
	go b.Write(append(encode(true, opPing, nil, nil), encode(true, byte(Text), []byte("ok"), nil)...))
	c.SetReadDeadline(time.Now().Add(time.Second))
	if _, data, err := c.ReadMessage(); err != nil || string(data) != "ok" {
		t.Fatalf("read %q: %v", data, err)
	}
}
func TestFailedPingCloses(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	c := newConn(a, nil, false, 8, "")
	defer c.Close()
	s := &Server{WriteTimeout: 10 * time.Millisecond}
	s.keepAlive(c, time.Millisecond)
	select {
	case <-c.closed:
	default:
		t.Error("connection left open")
	}
}
