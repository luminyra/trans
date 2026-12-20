package sse

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestServeEvents(t *testing.T) {
	s := Server{Retry: 5 * time.Second, InitialResponseDelay: -1}
	rw := httptest.NewRecorder()
	s.ServeEvents(rw, httptest.NewRequest("GET", "/events", nil), func(_ context.Context, emit EventEmitter) error {
		for _, e := range []Event{
			{ID: "1", Type: "order", Data: []byte("a\nb")},
			{Data: []byte("plain")},
			{Type: "done"},
		} {
			if err := emit(e); err != nil {
				return err
			}
		}
		for _, bad := range []Event{
			{Type: "x\ny"}, {Type: "x\r"}, {Type: "x\x00"}, {Type: "\xff"}, {ID: "1\n"}, {Data: []byte{0xff}},
		} {
			if emit(bad) == nil {
				t.Errorf("%+v accepted", bad)
			}
		}
		return nil
	}, nil)
	want := "retry: 5000\n\n" +
		"id: 1\nevent: order\ndata: a\ndata: b\n\n" +
		"data: plain\n\n" +
		"event: done\ndata: \n\n"
	if rw.Code != 200 || rw.Body.String() != want {
		t.Fatalf("response %d %q", rw.Code, rw.Body)
	}
}

func TestRetry(t *testing.T) {
	for _, tc := range []struct {
		retry time.Duration
		want  string
	}{
		{0, ""},
		{-time.Second, ""},
		{time.Microsecond, "retry: 1\n\n"},
		{1500 * time.Millisecond, "retry: 1500\n\n"},
	} {
		s := Server{Retry: tc.retry, InitialResponseDelay: -1}
		rw := httptest.NewRecorder()
		s.Serve(rw, httptest.NewRequest("GET", "/events", nil), func(_ context.Context, send Emitter) error {
			return send("", []byte("x"))
		}, nil)
		if body := rw.Body.String(); body != tc.want+"data: x\n\n" {
			t.Errorf("Retry %s: %q", tc.retry, body)
		}
	}
	// The retry field also leads the comment of an idle stream.
	synctest.Test(t, func(t *testing.T) {
		s := Server{Retry: time.Second, InitialResponseDelay: time.Millisecond}
		rw := httptest.NewRecorder()
		s.Serve(rw, httptest.NewRequest("GET", "/events", nil), func(context.Context, Emitter) error {
			time.Sleep(time.Second) // Past InitialResponseDelay.
			return nil
		}, nil)
		if !strings.HasPrefix(rw.Body.String(), "retry: 1000\n\n: connected\n\n") {
			t.Fatalf("idle stream %q", rw.Body)
		}
	})
}

type failAfter struct {
	*httptest.ResponseRecorder
	writes int
}

func (w *failAfter) Write(p []byte) (int, error) {
	if w.writes == 0 {
		return 0, context.Canceled
	}
	w.writes--
	return w.ResponseRecorder.Write(p)
}

func TestRetryWriteFailure(t *testing.T) {
	for writes := range 2 {
		s := Server{Retry: time.Second, InitialResponseDelay: -1}
		w := &failAfter{ResponseRecorder: httptest.NewRecorder(), writes: writes}
		var err error
		s.Serve(w, httptest.NewRequest("GET", "/events", nil), func(_ context.Context, send Emitter) error {
			err = send("", []byte("x"))
			return nil
		}, nil)
		if err == nil {
			t.Errorf("write %d failure not reported", writes+1)
		}
	}
}
