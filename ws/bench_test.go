package ws

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// echoStream returns every message it is sent.
type echoStream struct {
	ctx context.Context
	ch  chan []byte
}

func (s echoStream) Send(m []byte) error {
	select {
	case s.ch <- m:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s echoStream) Recv() ([]byte, error) {
	select {
	case m, ok := <-s.ch:
		if !ok {
			return nil, io.EOF
		}
		return m, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

func (s echoStream) CloseSend() error { close(s.ch); return nil }

// BenchmarkEcho measures one message round trip over a loopback connection.
func BenchmarkEcho(b *testing.B) {
	for name, size := range map[string]int{"64B": 64, "4KiB": 4 << 10} {
		b.Run(name, func(b *testing.B) {
			s := &Server{Logger: slog.New(slog.DiscardHandler)}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				s.Serve(w, r, func(ctx context.Context) (Stream, error) {
					return echoStream{ctx, make(chan []byte, 1)}, nil
				}, nil)
			}))
			defer srv.Close()
			conn, _, err := new(Dialer).Dial(context.Background(), "ws"+strings.TrimPrefix(srv.URL, "http"))
			if err != nil {
				b.Fatal(err)
			}
			defer conn.Close()
			msg := []byte(strings.Repeat("x", size))
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if err := conn.WriteMessage(Text, msg); err != nil {
					b.Fatal(err)
				}
				if _, _, err := conn.ReadMessage(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkWriteBatch writes 16 messages of 64 bytes from a server Conn to a
// loopback TCP peer that discards them, one call per message or one batch.
func BenchmarkWriteBatch(b *testing.B) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			peer, err := ln.Accept()
			if err != nil {
				return
			}
			go io.Copy(io.Discard, peer)
		}
	}()
	messages := make([][]byte, 16)
	for i := range messages {
		messages[i] = []byte(strings.Repeat("x", 64))
	}
	for _, name := range []string{"WriteMessage", "WriteMessages"} {
		b.Run(name, func(b *testing.B) {
			nc, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			conn := newConn(nc, nil, false, 1<<20, "")
			defer conn.Close()
			b.SetBytes(int64(len(messages) * 64))
			b.ReportAllocs()
			for b.Loop() {
				if name == "WriteMessages" {
					if err := conn.WriteMessages(Binary, messages); err != nil {
						b.Fatal(err)
					}
					continue
				}
				for _, m := range messages {
					if err := conn.WriteMessage(Binary, m); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
