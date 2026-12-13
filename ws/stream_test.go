package ws

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestEnqueueWaitsForAvailableSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		input := make(chan frame, 1)
		input <- frame{data: []byte("first")}
		done := make(chan error, 1)
		go func() {
			done <- enqueue(t.Context(), input, frame{data: []byte("second")}, 250*time.Millisecond, opened())
		}()
		synctest.Sleep(100 * time.Millisecond)
		select {
		case err := <-done:
			t.Fatalf("enqueue finished with a full queue: %v", err)
		default:
		}
		if got := string((<-input).data); got != "first" {
			t.Fatalf("first message = %q", got)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if got := string((<-input).data); got != "second" {
			t.Fatalf("second message = %q", got)
		}
	})
}

func TestEnqueueCancellationWhileFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		input := make(chan frame, 1)
		input <- frame{data: []byte("first")}
		done := make(chan error, 1)
		go func() {
			done <- enqueue(ctx, input, frame{data: []byte("second")}, 250*time.Millisecond, opened())
		}()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("enqueue = %v", err)
		}
	})
}

// opened returns the channel of a stream that has opened.
func opened() <-chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}

func TestEnqueueWaitsForOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		input := make(chan frame, 1)
		input <- frame{data: []byte("first")}
		open := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- enqueue(t.Context(), input, frame{data: []byte("second")}, 250*time.Millisecond, open)
		}()
		// A slow open does not count toward QueueWait.
		synctest.Sleep(time.Second)
		select {
		case err := <-done:
			t.Fatalf("enqueue finished before the stream opened: %v", err)
		default:
		}
		close(open)
		synctest.Sleep(250 * time.Millisecond)
		if err := <-done; !errors.Is(err, errBusy) {
			t.Fatalf("enqueue = %v, want errBusy after QueueWait", err)
		}
	})
}
