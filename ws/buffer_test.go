package ws

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

// payloadOf returns size deterministic bytes.
func payloadOf(size int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(i*7 + size)
	}
	return b
}

// readSizes are the payload sizes that cross the read-ahead field, the
// pooled buffer and the direct read.
var readSizes = []int{0, 1, 10, aheadSize - 8, aheadSize, aheadSize + 1, 125, 126, 1000,
	readBufSize - 20, readBufSize, readBufSize + 1, 65536, readChunk + 3}

func TestReadAcrossBuffers(t *testing.T) {
	var input []byte
	for _, size := range readSizes {
		input = append(input, clientFrame(opBinary, payloadOf(size))...)
	}
	for name, wrap := range map[string]func(io.Reader) io.Reader{
		"whole":    func(r io.Reader) io.Reader { return r },
		"one byte": iotest.OneByteReader,
		"half":     iotest.HalfReader,
		"data err": iotest.DataErrReader,
		"random":   func(r io.Reader) io.Reader { return &randomReader{r: r, rand: rand.New(rand.NewPCG(1, 2))} },
	} {
		t.Run(name, func(t *testing.T) {
			fc := &fakeConn{in: wrap(bytes.NewReader(input))}
			c := newConn(fc, nil, false, 1<<20, "")
			for _, size := range readSizes {
				kind, got, err := c.ReadMessage()
				if err != nil || kind != Binary || !bytes.Equal(got, payloadOf(size)) {
					t.Fatalf("size %d: %d, %d bytes, %v", size, kind, len(got), err)
				}
			}
			if c.rbuf != nil || c.unread != nil {
				t.Fatalf("buffers held after the last frame: rbuf=%t, %d unread bytes", c.rbuf != nil, len(c.unread))
			}
			if _, _, err := c.ReadMessage(); err != io.EOF {
				t.Fatalf("after the frames: %v", err)
			}
		})
	}
}

// randomReader returns between 1 and 300 bytes from each read.
type randomReader struct {
	r    io.Reader
	rand *rand.Rand
}

func (r *randomReader) Read(p []byte) (int, error) {
	return r.r.Read(p[:min(len(p), 1+r.rand.IntN(300))])
}

func TestReadHoldsNoBufferWhenIdle(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	server := newConn(b, nil, false, 1<<20, "")
	defer server.Close()
	go func() {
		// Two messages in one write, the second cut in the middle.
		second := clientFrame(opBinary, payloadOf(300))
		a.Write(append(clientFrame(opBinary, payloadOf(500)), second[:100]...))
		time.Sleep(10 * time.Millisecond)
		a.Write(second[100:])
	}()
	for _, size := range []int{500, 300} {
		if _, got, err := server.ReadMessage(); err != nil || !bytes.Equal(got, payloadOf(size)) {
			t.Fatalf("size %d: %d bytes, %v", size, len(got), err)
		}
	}
	if server.rbuf != nil || server.unread != nil {
		t.Fatal("buffers held between messages")
	}
}

func TestReadAfterHandshakeBytes(t *testing.T) {
	frames := append(clientFrame(opText, []byte("early")), clientFrame(opBinary, payloadOf(5000))...)
	for _, cut := range []int{1, 3, 7, 11, 200, len(frames)} {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			fc := &fakeConn{in: bytes.NewReader(frames[cut:])}
			c := newConn(fc, bytes.Clone(frames[:cut]), false, 1<<20, "")
			if _, got, err := c.ReadMessage(); err != nil || string(got) != "early" {
				t.Fatalf("first = %q, %v", got, err)
			}
			if _, got, err := c.ReadMessage(); err != nil || !bytes.Equal(got, payloadOf(5000)) {
				t.Fatalf("second = %d bytes, %v", len(got), err)
			}
			if _, _, err := c.ReadMessage(); err != io.EOF {
				t.Fatalf("after the frames: %v", err)
			}
		})
	}
}

func TestReadTruncated(t *testing.T) {
	frame := clientFrame(opBinary, payloadOf(6000))
	for _, n := range []int{1, 2, 5, 7, 100, 5000} {
		c, _ := reading(false, 1<<20, frame[:n])
		if _, _, err := c.ReadMessage(); err != io.ErrUnexpectedEOF {
			t.Fatalf("%d bytes: %v", n, err)
		}
		if c.rbuf != nil || c.unread != nil {
			t.Fatalf("%d bytes: buffers held after an error", n)
		}
	}
	c, _ := reading(false, 1<<20)
	if _, _, err := c.ReadMessage(); err != io.EOF {
		t.Fatalf("empty input: %v", err)
	}
}

// countingConn counts the writes that reach the network.
type countingConn struct {
	net.Conn
	writes int
	out    bytes.Buffer
}

func (c *countingConn) Write(p []byte) (int, error) { c.writes++; return c.out.Write(p) }
func (c *countingConn) SetWriteDeadline(time.Time) error {
	return nil
}

func TestWriteMessages(t *testing.T) {
	small := [][]byte{[]byte("a"), nil, payloadOf(125), payloadOf(126), payloadOf(1000)}
	many := make([][]byte, 300)
	for i := range many {
		many[i] = payloadOf(i % 90)
	}
	mixed := [][]byte{payloadOf(10), payloadOf(copyLimit + 1), payloadOf(20), payloadOf(70000), payloadOf(30)}
	full := [][]byte{payloadOf(writeBufSize - 20), payloadOf(copyLimit + 1), payloadOf(copyLimit), payloadOf(3)}
	for _, tc := range []struct {
		name     string
		messages [][]byte
		writes   int // by a server Conn, without writev
	}{
		{"small", small, 1},
		{"many", many, 2},
		{"mixed", mixed, 5},
		{"full", full, 5},
		{"one large", [][]byte{payloadOf(20000)}, 2},
	} {
		for _, client := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s client=%t", tc.name, client), func(t *testing.T) {
				cc := &countingConn{}
				c := newConn(cc, nil, client, 1<<20, "")
				if err := c.WriteMessages(Binary, tc.messages); err != nil {
					t.Fatal(err)
				}
				if !client && cc.writes != tc.writes {
					t.Errorf("%d writes, want %d", cc.writes, tc.writes)

				}
				for i, want := range tc.messages {
					fin, op, got, masked := decodeFrame(t, &cc.out)
					if !fin || op != opBinary || masked != client || !bytes.Equal(got, want) {
						t.Fatalf("message %d: fin=%t op=%d masked=%t, %d bytes, want %d", i, fin, op, masked, len(got), len(want))
					}
				}
				if cc.out.Len() != 0 {
					t.Fatalf("%d bytes after the frames", cc.out.Len())
				}
			})
		}
	}
}

func TestWriteMessagesOverTCP(t *testing.T) {
	// Over a TCP connection, a batch with large payloads is one writev.
	address := upgradeServer(t, &Server{PingInterval: -1}, func(c *Conn) {
		messages := [][]byte{[]byte("one"), payloadOf(copyLimit + 1), []byte("three"), payloadOf(100000)}
		if err := c.WriteMessages(Binary, messages); err != nil {
			t.Error(err)
		}
		c.ReadMessage()
	})
	c, _, err := new(Dialer).Dial(t.Context(), address)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	c.SetReadDeadline(time.Now().Add(2 * time.Second))
	for _, want := range [][]byte{[]byte("one"), payloadOf(copyLimit + 1), []byte("three"), payloadOf(100000)} {
		if _, got, err := c.ReadMessage(); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("got %d bytes, %v; want %d", len(got), err, len(want))
		}
	}
}

func TestWriteMessagesRules(t *testing.T) {
	c, fc := reading(false, 1<<20)
	if err := c.WriteMessages(opClose, [][]byte{nil}); err == nil {
		t.Fatal("close accepted as a message type")
	}
	if err := c.WriteMessages(Text, nil); err != nil || fc.out.Len() != 0 {
		t.Fatalf("empty batch: %v, wrote %d bytes", err, fc.out.Len())
	}
	if err := c.WriteClose(CloseNormal, ""); err != nil {
		t.Fatal(err)
	}
	if err := c.WriteMessages(Text, [][]byte{[]byte("late")}); !errors.Is(err, errCloseSent) {
		t.Fatalf("batch after close = %v", err)
	}
	failing := newConn(failingWriter{}, nil, false, 1<<20, "")
	err := failing.WriteMessages(Text, [][]byte{[]byte("x"), payloadOf(copyLimit + 1)})
	if err == nil || failing.WriteMessage(Text, nil) != err {
		t.Fatalf("failed batch = %v", err)
	}
}

type failingWriter struct{ net.Conn }

func (failingWriter) Write([]byte) (int, error)        { return 0, errors.New("broken") }
func (failingWriter) SetWriteDeadline(time.Time) error { return nil }

func TestAddresses(t *testing.T) {
	remotes := make(chan [2]net.Addr, 1)
	address := upgradeServer(t, &Server{PingInterval: -1}, func(c *Conn) {
		remotes <- [2]net.Addr{c.LocalAddr(), c.RemoteAddr()}
	})
	c, _, err := new(Dialer).Dial(t.Context(), address)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got := <-remotes
	if got[0].String() != strings.TrimPrefix(address, "ws://") || got[1].String() != c.LocalAddr().String() || c.RemoteAddr().String() != got[0].String() {
		t.Fatalf("server local %v remote %v, client local %v remote %v", got[0], got[1], c.LocalAddr(), c.RemoteAddr())
	}
}
