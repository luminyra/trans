package sse

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"
)

// streamWriter discards the response and supports flushing and deadlines,
// as an HTTP/1 connection does.
type streamWriter struct{ h http.Header }

func (w *streamWriter) Header() http.Header              { return w.h }
func (w *streamWriter) Write(p []byte) (int, error)      { return len(p), nil }
func (w *streamWriter) WriteHeader(int)                  {}
func (w *streamWriter) Flush()                           {}
func (w *streamWriter) SetWriteDeadline(time.Time) error { return nil }

func BenchmarkEmit(b *testing.B) {
	for name, data := range map[string][]byte{
		"small":     []byte(`{"value":"hello world event payload"}`),
		"1KiB":      []byte(`{"value":"` + strings.Repeat("x", 1000) + `"}`),
		"multiline": []byte(strings.Repeat("line of text\n", 8)),
	} {
		b.Run(name, func(b *testing.B) {
			s := &Server{InitialResponseDelay: -1, HeartbeatInterval: -1}
			r, _ := http.NewRequest("GET", "/events", nil)
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			s.Serve(&streamWriter{h: http.Header{}}, r, func(_ context.Context, emit Emitter) error {
				for b.Loop() {
					if err := emit("id-1", data); err != nil {
						b.Fatal(err)
					}
				}
				return nil
			}, nil)
		})
	}
}
