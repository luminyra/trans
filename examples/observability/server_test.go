package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/luminyra/obs/telemetry"
	"github.com/luminyra/trans/rest"
)

func TestCommand(t *testing.T) {
	for _, pair := range [][2]string{{"127.0.0.1:0", "bad address"}, {"bad address", "127.0.0.1:0"}} {
		if code := command(t.Context(), pair[0], pair[1]); code != 1 {
			t.Errorf("bind failure exit code = %d", code)
		}
	}
	gw := rest.New(nil, rest.Options{})
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for i := range 2 {
		_, err := newHandler(gw, telemetry.New(), logger)
		if (err == nil) != (i == 0) {
			t.Fatalf("register %d = %v", i, err)
		}
	}
}

func TestServeOrderHealthAndShutdown(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	done := make(chan int, 1)
	go func() { done <- command(ctx, addr, "127.0.0.1:0") }()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/v1/health/orders.v1.OrderService", nil)
	if err != nil {
		t.Fatal(err)
	}
	for {
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("HTTP status = %d", resp.StatusCode)
			}
			break
		}
		select {
		case code := <-done:
			t.Fatalf("server exited before serving health, code %d", code)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		default:
		}
	}
	cancel()
	if code := <-done; code != 0 {
		t.Errorf("shutdown exit code = %d", code)
	}
}
