package sse_test

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/luminyra/trans/sse"
)

type got struct{ id, typ, data string }

func readAll(t *testing.T, r *sse.Reader) []got {
	t.Helper()
	var out []got
	for {
		e, err := r.Next()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		out = append(out, got{e.ID, e.Type, string(e.Data)})
	}
}

func TestReaderParsesFields(t *testing.T) {
	cases := map[string]struct {
		in   string
		want []got
	}{
		"lf":            {"data: a\n\ndata: b\n\n", []got{{"", "", "a"}, {"", "", "b"}}},
		"crlf":          {"data: a\r\n\r\ndata: b\r\n\r\n", []got{{"", "", "a"}, {"", "", "b"}}},
		"cr":            {"data: a\r\rdata: b\r\r", []got{{"", "", "a"}, {"", "", "b"}}},
		"multiline":     {"data: a\ndata:b\ndata:  c\n\n", []got{{"", "", "a\nb\n c"}}},
		"event type":    {"event: message_start\ndata: {}\n\ndata: x\n\n", []got{{"", "message_start", "{}"}, {"", "", "x"}}},
		"comment":       {": ping\n\n:\ndata: a\n\n", []got{{"", "", "a"}}},
		"no data":       {"event: x\n\ndata: a\n\n", []got{{"", "", "a"}}},
		"id persists":   {"id: 1\ndata: a\n\ndata: b\n\nid\ndata: c\n\n", []got{{"1", "", "a"}, {"1", "", "b"}, {"", "", "c"}}},
		"id nul":        {"id: 1\ndata: a\n\nid: 2\x003\ndata: b\n\n", []got{{"1", "", "a"}, {"1", "", "b"}}},
		"bom":           {"\xef\xbb\xbfdata: a\n\n", []got{{"", "", "a"}}},
		"empty data":    {"data\n\ndata:\n\n", []got{{"", "", ""}, {"", "", ""}}},
		"unknown field": {"foo: bar\ndata: a\n\n", []got{{"", "", "a"}}},
		"eof no blank":  {"data: a\n\ndata: [DONE]", []got{{"", "", "a"}, {"", "", "[DONE]"}}},
		"eof after lf":  {"data: a\n", []got{{"", "", "a"}}},
		"empty":         {"", nil},
	}
	for name, c := range cases {
		for _, chunked := range []bool{false, true} {
			var src io.Reader = strings.NewReader(c.in)
			if chunked {
				src = iotest.OneByteReader(src)
			}
			out := readAll(t, sse.NewReader(src))
			if len(out) != len(c.want) {
				t.Fatalf("%s chunked=%v: got %q, want %q", name, chunked, out, c.want)
			}
			for i := range out {
				if out[i] != c.want[i] {
					t.Fatalf("%s chunked=%v: event %d = %q, want %q", name, chunked, i, out[i], c.want[i])
				}
			}
		}
	}
}

func TestReaderRetry(t *testing.T) {
	r := sse.NewReader(strings.NewReader("retry: 1500\ndata: a\n\nretry: x\ndata: b\n\n"))
	readAll(t, r)
	if r.Retry() != 1500*time.Millisecond {
		t.Fatalf("Retry = %v", r.Retry())
	}
}

func TestReaderLastEventID(t *testing.T) {
	r := sse.NewReader(strings.NewReader("id: 7\ndata: a\n\n"))
	readAll(t, r)
	if r.LastEventID() != "7" {
		t.Fatalf("LastEventID = %q", r.LastEventID())
	}
}

func TestReaderTooLarge(t *testing.T) {
	for _, in := range []string{
		"data: " + strings.Repeat("x", 64) + "\n\n",
		"data: " + strings.Repeat("x", 30) + "\ndata: " + strings.Repeat("x", 30) + "\n\n",
		strings.Repeat("x", 5000),
	} {
		r := sse.NewReader(strings.NewReader(in))
		r.MaxEventSize = 40
		if _, err := r.Next(); !errors.Is(err, sse.ErrEventTooLarge) {
			t.Fatalf("err = %v", err)
		}
	}
}

func TestReaderError(t *testing.T) {
	boom := errors.New("boom")
	r := sse.NewReader(io.MultiReader(strings.NewReader("data: a\n\ndata: b"), iotest.ErrReader(boom)))
	if e, err := r.Next(); err != nil || string(e.Data) != "a" {
		t.Fatalf("first = %q, %v", e.Data, err)
	}
	if _, err := r.Next(); !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
}

func TestReaderEOFIsSticky(t *testing.T) {
	r := sse.NewReader(strings.NewReader("data: a"))
	readAll(t, r)
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("err = %v", err)
	}
}

func BenchmarkReader(b *testing.B) {
	chunk := `event: content_block_delta` + "\n" + `data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hello"}}` + "\n\n"
	body := strings.Repeat(chunk, 100)
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		r := sse.NewReader(strings.NewReader(body))
		for {
			if _, err := r.Next(); err != nil {
				break
			}
		}
	}
}
