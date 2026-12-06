package ws

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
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
			conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
			if err != nil {
				b.Fatal(err)
			}
			defer conn.Close()
			msg := []byte(strings.Repeat("x", size))
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
					b.Fatal(err)
				}
				if _, _, err := conn.ReadMessage(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
