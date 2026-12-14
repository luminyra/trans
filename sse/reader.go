package sse

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strconv"
	"time"
)

// DefaultMaxEventSize is the largest event a [Reader] accepts when
// MaxEventSize is zero.
const DefaultMaxEventSize = 8 << 20

// ErrEventTooLarge reports an event, or a single line, larger than the
// reader's MaxEventSize.
var ErrEventTooLarge = errors.New("sse: event too large")

// Reader parses an event stream, such as the body of a response with
// Content-Type text/event-stream, as the WHATWG HTML standard specifies: lines
// end in CRLF, LF or CR; a leading byte order mark is skipped; lines starting
// with a colon are comments; data fields join with LF; a blank line
// dispatches the event; an event with no data field is not dispatched. The
// event ID persists across events until another id field changes it, and an
// id containing NUL is ignored. Unlike a browser, the reader also dispatches
// a final event that the stream ends without a blank line after, because
// many HTTP APIs end their streams that way.
//
// A Reader is not safe for concurrent use.
type Reader struct {
	// MaxEventSize bounds the bytes of one event's data and of any single
	// line. Zero uses [DefaultMaxEventSize].
	MaxEventSize int

	br       *bufio.Reader
	line     []byte
	data     []byte
	typ      []byte
	id       string
	lastType string
	retry    time.Duration
	started  bool
	skipLF   bool
	hasData  bool
	finished bool
}

// NewReader returns a Reader that reads events from r.
func NewReader(r io.Reader) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, 4096)}
}

// Next returns the next event. The event's Data is valid until the next call
// to Next. Type is empty for the default "message" type. At the end of the
// stream Next returns io.EOF; other errors come from the underlying reader
// or are [ErrEventTooLarge].
func (r *Reader) Next() (Event, error) {
	if r.finished {
		return Event{}, io.EOF
	}
	r.data = r.data[:0]
	r.typ = r.typ[:0]
	r.hasData = false
	for {
		line, err := r.readLine()
		if err != nil {
			if err == io.EOF {
				r.finished = true
				if r.hasData {
					return r.event(), nil
				}
			}
			return Event{}, err
		}
		if len(line) == 0 {
			if r.hasData {
				return r.event(), nil
			}
			r.typ = r.typ[:0]
			continue
		}
		if err := r.field(line); err != nil {
			return Event{}, err
		}
	}
}

// Retry returns the reconnection delay that the stream last sent in a retry
// field, or zero if it sent none.
func (r *Reader) Retry() time.Duration { return r.retry }

// LastEventID returns the current event ID, which a client sends in the
// Last-Event-ID header when it reconnects.
func (r *Reader) LastEventID() string { return r.id }

func (r *Reader) event() Event {
	if string(r.typ) != r.lastType {
		r.lastType = string(r.typ)
	}
	return Event{ID: r.id, Type: r.lastType, Data: r.data}
}

func (r *Reader) field(line []byte) error {
	if line[0] == ':' {
		return nil
	}
	name, value := line, []byte(nil)
	if before, after, ok := bytes.Cut(line, []byte{':'}); ok {
		name, value = before, after
		if len(value) > 0 && value[0] == ' ' {
			value = value[1:]
		}
	}
	switch string(name) {
	case "data":
		if r.hasData {
			r.data = append(r.data, '\n')
		}
		if len(r.data)+len(value) > r.max() {
			return ErrEventTooLarge
		}
		r.data = append(r.data, value...)
		r.hasData = true
	case "event":
		r.typ = append(r.typ[:0], value...)
	case "id":
		if bytes.IndexByte(value, 0) < 0 && string(value) != r.id {
			r.id = string(value)
		}
	case "retry":
		if ms, err := strconv.ParseUint(string(value), 10, 63); err == nil {
			r.retry = time.Duration(min(ms, uint64(1<<63-1)/uint64(time.Millisecond))) * time.Millisecond
		}
	}
	return nil
}

func (r *Reader) max() int {
	if r.MaxEventSize > 0 {
		return r.MaxEventSize
	}
	return DefaultMaxEventSize
}

// readLine returns the next line without its terminator. The slice is valid
// until the next call.
func (r *Reader) readLine() ([]byte, error) {
	r.line = r.line[:0]
	for {
		n := r.br.Buffered()
		if n == 0 {
			if _, err := r.br.Peek(1); err != nil {
				if err == io.EOF && len(r.line) > 0 {
					return r.line, nil
				}
				return nil, err
			}
			n = r.br.Buffered()
		}
		b, _ := r.br.Peek(n)
		if r.skipLF {
			r.skipLF = false
			if b[0] == '\n' {
				_, _ = r.br.Discard(1)
				continue
			}
		}
		if !r.started {
			if len(b) < 3 && bytes.HasPrefix([]byte("\xef\xbb\xbf"), b) {
				if _, err := r.br.Peek(3); err == nil {
					continue
				}
			}
			r.started = true
			if bytes.HasPrefix(b, []byte("\xef\xbb\xbf")) {
				_, _ = r.br.Discard(3)
				continue
			}
		}
		i := bytes.IndexAny(b, "\r\n")
		if i < 0 {
			if len(r.line)+len(b) > r.max() {
				return nil, ErrEventTooLarge
			}
			r.line = append(r.line, b...)
			_, _ = r.br.Discard(len(b))
			continue
		}
		if len(r.line)+i > r.max() {
			return nil, ErrEventTooLarge
		}
		r.line = append(r.line, b[:i]...)
		r.skipLF = b[i] == '\r'
		_, _ = r.br.Discard(i + 1)
		return r.line, nil
	}
}
