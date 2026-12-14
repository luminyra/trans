package sse

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestEventFramingAndDisconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s Server
		stopped := make(chan struct{})
		server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.Serve(w, r, func(ctx context.Context, send Emitter) error {
				defer close(stopped)
				if err := send("evt-1", []byte("hello\r\n\r世界\n")); err != nil {
					t.Error(err)
					return err
				}
				<-ctx.Done()
				return send("", nil)
			}, nil)
		}))
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://example.test/events", nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if res.Header.Get("Content-Type") != "text/event-stream" {
			t.Fatal(res.Header)
		}
		want := "id: evt-1\ndata: hello\ndata: \ndata: 世界\ndata: \n\n"
		b := make([]byte, len(want))
		if _, err := io.ReadFull(res.Body, b); err != nil || string(b) != want {
			t.Fatalf("frame %q, %v", b, err)
		}
		cancel()
		res.Body.Close()
		// The bubble's clock moves only once every goroutine in it is
		// blocked, so the timeout fires only if the subscription never ends,
		// however long the disconnect takes to reach the handler.
		select {
		case <-stopped:
		case <-time.After(time.Minute):
			t.Fatal("subscription still active")
		}
		if err = s.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestDrainAndBoundedShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s Server
		release := make(chan struct{})
		cancelled := make(chan struct{})
		server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.Serve(w, r, func(ctx context.Context, send Emitter) error {
				if err := send("", []byte("ok")); err != nil {
					return err
				}
				<-ctx.Done()
				close(cancelled)
				<-release
				return nil
			}, nil)
		}))
		resp, err := server.Client().Get("http://example.test/events")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if line, err := bufio.NewReader(resp.Body).ReadString('\n'); err != nil || line != "data: ok\n" {
			t.Fatalf("first line %q, %v", line, err)
		}
		s.Drain()
		<-cancelled
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		result := make(chan error, 1)
		go func() { result <- s.Shutdown(ctx) }()
		synctest.Sleep(time.Second)
		if err := <-result; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		res, err := server.Client().Get("http://example.test/events")
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != http.StatusServiceUnavailable {
			t.Fatal(res.Status)
		}
		close(release)
		if err := s.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

type failingWriter struct {
	*httptest.ResponseRecorder
	writeErr error
	flushErr error
}

func (w failingWriter) SetWriteDeadline(time.Time) error { return nil }
func (w failingWriter) Write(p []byte) (int, error) {
	if w.writeErr != nil {
		return 0, w.writeErr
	}
	return w.ResponseRecorder.Write(p)
}
func (w failingWriter) FlushError() error { return w.flushErr }

func TestStreamErrors(t *testing.T) {
	s := Server{Logger: slog.New(slog.DiscardHandler)}
	r := httptest.NewRequest("GET", "/events", nil)
	writeFail := errors.New("write failed")
	for _, tc := range []struct {
		name, id   string
		data       []byte
		newWriter  func(*httptest.ResponseRecorder) http.ResponseWriter
		wantStatus int
	}{
		{"id injection", "bad\n", nil, func(w *httptest.ResponseRecorder) http.ResponseWriter { return w }, 500},
		{"invalid utf8", "", []byte{0xff}, func(w *httptest.ResponseRecorder) http.ResponseWriter { return w }, 500},
		{"write error", "e", nil, func(w *httptest.ResponseRecorder) http.ResponseWriter {
			return failingWriter{ResponseRecorder: w, writeErr: writeFail}
		}, 200},
		{"flush error", "", nil, func(w *httptest.ResponseRecorder) http.ResponseWriter {
			return failingWriter{ResponseRecorder: w, flushErr: writeFail}
		}, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rw := httptest.NewRecorder()
			s.Serve(tc.newWriter(rw), r, func(_ context.Context, send Emitter) error {
				err := send(tc.id, tc.data)
				if err == nil {
					t.Fatal("expected error")
				}
				return err
			}, nil)
			if rw.Code != tc.wantStatus {
				t.Fatal(rw.Result())
			}
		})
	}
	rw := httptest.NewRecorder()
	s.Serve(rw, r, func(context.Context, Emitter) error { return writeFail }, func(w http.ResponseWriter, _ *http.Request, err error) {
		if err != writeFail {
			t.Fatal(err)
		}
		w.WriteHeader(403)
	})
	if rw.Code != 403 {
		t.Fatal(rw.Code)
	}
	rw = httptest.NewRecorder()
	s.Serve(rw, r, func(context.Context, Emitter) error { return nil }, nil)
	if rw.Code != 200 || !strings.HasPrefix(rw.Header().Get("Content-Type"), "text/event-stream") {
		t.Fatal(rw.Result())
	}
}

func TestIdleSubscriptionFlushesBeforeFirstEvent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var s Server
		s.Logger = slog.New(slog.DiscardHandler)
		release := make(chan struct{})
		server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.Serve(w, r, func(ctx context.Context, send Emitter) error {
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
				if err := send("evt-1", []byte("ready")); err != nil {
					return err
				}
				return errors.New("stream ended")
			}, func(http.ResponseWriter, *http.Request, error) {
				t.Error("HTTP error handler called after streaming began")
			})
		}))
		start := time.Now()
		resp, err := server.Client().Get("http://example.test/events")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" ||
			time.Since(start) != 250*time.Millisecond {
			t.Fatalf("idle response = %s, headers %v, elapsed %s", resp.Status, resp.Header, time.Since(start))
		}
		reader := bufio.NewReader(resp.Body)
		comment := make([]byte, len(": connected\n\n"))
		if _, err := io.ReadFull(reader, comment); err != nil || string(comment) != ": connected\n\n" {
			t.Fatalf("startup frame = %q, %v", comment, err)
		}
		close(release)
		data, err := io.ReadAll(reader)
		if err != nil || string(data) != "id: evt-1\ndata: ready\n\n" {
			t.Fatalf("event = %q, %v", data, err)
		}
	})
}

func TestDrainingRejectionGoesToOnError(t *testing.T) {
	var s Server
	s.Drain()
	var got error
	w := httptest.NewRecorder()
	s.Serve(w, httptest.NewRequest(http.MethodGet, "/events", nil), func(context.Context, Emitter) error {
		t.Error("run called while draining")
		return nil
	}, func(w http.ResponseWriter, _ *http.Request, err error) {
		got = err
		w.WriteHeader(http.StatusTeapot)
	})
	coded, ok := got.(interface{ HTTPStatus() int })
	if !ok || coded.HTTPStatus() != http.StatusServiceUnavailable || got.Error() != "Service Unavailable" || w.Code != http.StatusTeapot {
		t.Fatalf("onError got %v, response %d", got, w.Code)
	}
}

func TestInitialResponseErrorPolicy(t *testing.T) {
	for _, tc := range []struct {
		name  string
		delay time.Duration
		wait  time.Duration
	}{
		{"initial error wins", 250 * time.Millisecond, 100 * time.Millisecond},
		{"early response disabled", -1, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := Server{InitialResponseDelay: tc.delay}
				res := httptest.NewRecorder()
				r := httptest.NewRequest(http.MethodGet, "/events", nil)
				s.Serve(failingWriter{ResponseRecorder: res}, r, func(context.Context, Emitter) error {
					synctest.Sleep(tc.wait)
					return errors.New("unauthorized")
				}, func(w http.ResponseWriter, _ *http.Request, err error) {
					http.Error(w, err.Error(), http.StatusUnauthorized)
				})
				if res.Code != http.StatusUnauthorized || res.Body.String() != "unauthorized\n" {
					t.Fatalf("response = %d %q", res.Code, res.Body)
				}
			})
		})
	}
}

func TestStartupFlushFailureCancelsSubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := Server{Logger: slog.New(slog.DiscardHandler), InitialResponseDelay: time.Millisecond}
		res := httptest.NewRecorder()
		writer := failingWriter{ResponseRecorder: res, flushErr: errors.New("flush failed")}
		s.Serve(writer, httptest.NewRequest(http.MethodGet, "/events", nil), func(ctx context.Context, _ Emitter) error {
			<-ctx.Done()
			return ctx.Err()
		}, nil)
		if res.Body.String() != ": connected\n\n" {
			t.Fatalf("startup frame = %q", res.Body)
		}
	})
}

type heartbeatRecorder struct {
	failingWriter
	mu sync.Mutex
}

func (w *heartbeatRecorder) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.failingWriter.Write(p)
}

func (w *heartbeatRecorder) body() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.Body.String()
}

func TestHeartbeat(t *testing.T) {
	for _, tc := range []struct {
		name          string
		set, interval time.Duration
	}{
		{"default", 0, 15 * time.Second},
		{"custom", 2 * time.Second, 2 * time.Second},
		{"disabled", -1, 15 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := Server{HeartbeatInterval: tc.set, InitialResponseDelay: -1}
				res := &heartbeatRecorder{ResponseRecorder: httptest.NewRecorder()}
				assertBody := func(want string) {
					t.Helper()
					synctest.Wait()
					if got := res.body(); got != want {
						t.Errorf("body = %q, want %q", got, want)
					}
				}
				s.Serve(res, httptest.NewRequest(http.MethodGet, "/events", nil),
					func(_ context.Context, send Emitter) error {
						synctest.Sleep(2 * tc.interval)
						assertBody("")
						if err := send("", []byte("first")); err != nil {
							return err
						}
						synctest.Sleep(tc.interval / 2)
						if err := send("", []byte("second")); err != nil {
							return err
						}
						const events = "data: first\n\ndata: second\n\n"
						synctest.Sleep(tc.interval - time.Nanosecond)
						assertBody(events)
						synctest.Sleep(time.Nanosecond)
						want := events
						if tc.set >= 0 {
							want += ":\n\n"
						}
						assertBody(want)
						synctest.Sleep(tc.interval)
						if tc.set >= 0 {
							want += ":\n\n"
						}
						assertBody(want)
						return nil
					}, nil)
			})
		})
	}
}

func TestHeartbeatAfterInitialComment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := Server{InitialResponseDelay: time.Second, HeartbeatInterval: 2 * time.Second}
		res := &heartbeatRecorder{ResponseRecorder: httptest.NewRecorder()}
		s.Serve(res, httptest.NewRequest(http.MethodGet, "/events", nil),
			func(context.Context, Emitter) error {
				synctest.Sleep(3*time.Second - time.Nanosecond)
				synctest.Wait()
				if got := res.body(); got != ": connected\n\n" {
					t.Errorf("before heartbeat = %q", got)
				}
				synctest.Sleep(time.Nanosecond)
				synctest.Wait()
				if got := res.body(); got != ": connected\n\n:\n\n" {
					t.Errorf("after heartbeat = %q", got)
				}
				return nil
			}, nil)
	})
}

// A large event is framed correctly, and the next event after it does not
// reuse its buffer.
func TestLargeEventBuffer(t *testing.T) {
	var s Server
	s.InitialResponseDelay, s.HeartbeatInterval = -1, -1
	w := &streamWriter{h: http.Header{}}
	var out strings.Builder
	large := strings.Repeat("x", maxRetainedFrame+1)
	s.Serve(&recordingWriter{streamWriter: w, out: &out}, httptest.NewRequest("GET", "/", nil), func(_ context.Context, emit Emitter) error {
		for _, data := range []string{large, "small"} {
			if err := emit("", []byte(data)); err != nil {
				return err
			}
		}
		return nil
	}, nil)
	if want := "data: " + large + "\n\ndata: small\n\n"; out.String() != want {
		t.Fatalf("body has %d bytes, want %d", out.Len(), len(want))
	}
}

type recordingWriter struct {
	*streamWriter
	out *strings.Builder
}

func (w *recordingWriter) Write(p []byte) (int, error) { return w.out.Write(p) }

// deadlineWriter records the write deadlines that Serve sets.
type deadlineWriter struct {
	*httptest.ResponseRecorder
	deadlines *[]time.Time
}

func (w deadlineWriter) SetWriteDeadline(t time.Time) error {
	*w.deadlines = append(*w.deadlines, t)
	return nil
}

func TestWriterWithoutDeadlines(t *testing.T) {
	// httptest.ResponseRecorder supports neither deadlines nor Unwrap.
	var s Server
	rw := httptest.NewRecorder()
	s.Serve(rw, httptest.NewRequest("GET", "/events", nil), func(_ context.Context, send Emitter) error {
		return send("1", []byte("hello"))
	}, nil)
	if rw.Code != 200 || rw.Body.String() != "id: 1\ndata: hello\n\n" || rw.Header().Get("X-Accel-Buffering") != "no" {
		t.Fatalf("response %d %v %q", rw.Code, rw.Header(), rw.Body)
	}
}

func TestFinalWriteDeadline(t *testing.T) {
	var deadlines []time.Time
	s := Server{WriteTimeout: time.Minute}
	s.Serve(deadlineWriter{httptest.NewRecorder(), &deadlines}, httptest.NewRequest("GET", "/events", nil), func(_ context.Context, send Emitter) error {
		return send("", []byte("x"))
	}, nil)
	// One deadline for the frame, cleared after it, then one for the writes
	// net/http makes after Serve returns.
	if len(deadlines) != 3 || deadlines[1] != (time.Time{}) || time.Until(deadlines[2]) < 50*time.Second {
		t.Fatalf("deadlines %v", deadlines)
	}
}

type statusErr int

func (e statusErr) Error() string   { return "private detail" }
func (e statusErr) HTTPStatus() int { return int(e) }

func TestErrorBeforeResponse(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name   string
		ctx    context.Context
		err    error
		status int
		code   string
		logged bool
	}{
		{"internal", context.Background(), errors.New("private detail"), 500, "INTERNAL", true},
		{"not found", context.Background(), fmt.Errorf("load: %w", statusErr(404)), 404, "NOT_FOUND", false},
		{"unavailable", context.Background(), statusErr(502), 502, "INTERNAL", true},
		{"invalid status", context.Background(), statusErr(200), 500, "INTERNAL", true},
		{"canceled", canceled, context.Canceled, 503, "UNAVAILABLE", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs strings.Builder
			s := Server{Logger: slog.New(slog.NewTextHandler(&logs, nil))}
			rw := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(tc.ctx, "GET", "/events", nil)
			s.Serve(rw, r, func(context.Context, Emitter) error { return tc.err }, nil)
			body := rw.Body.String()
			if rw.Code != tc.status || !strings.Contains(body, `"code":"`+tc.code+`"`) || strings.Contains(body, "private") {
				t.Fatalf("response %d %s", rw.Code, body)
			}
			if logged := strings.Contains(logs.String(), "private detail"); logged != tc.logged {
				t.Fatalf("logged = %t: %s", logged, logs.String())
			}
		})
	}
}

func TestProblemCode(t *testing.T) {
	for status, code := range map[int]string{
		400: "INVALID_ARGUMENT", 415: "INVALID_ARGUMENT", 401: "UNAUTHENTICATED", 403: "PERMISSION_DENIED",
		404: "NOT_FOUND", 409: "ABORTED", 405: "UNIMPLEMENTED", 501: "UNIMPLEMENTED", 413: "RESOURCE_EXHAUSTED",
		429: "RESOURCE_EXHAUSTED", 503: "UNAVAILABLE", 504: "DEADLINE_EXCEEDED", 418: "INVALID_ARGUMENT", 500: "INTERNAL",
	} {
		if got := problemCode(status); got != code {
			t.Errorf("problemCode(%d) = %s, want %s", status, got, code)
		}
	}
}
