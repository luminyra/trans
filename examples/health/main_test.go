package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/luminyra/trans/rpc"
)

func TestHealthExample(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	main()
	if err := run(ctx, "invalid address"); err == nil {
		t.Fatal("invalid bind address was accepted")
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	if err := run(canceled, "127.0.0.1:0"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled call = %v", err)
	}
	endpoint := rpc.NewEndpoint("127.0.0.1:0", rpc.Options{})
	t.Cleanup(func() { _ = endpoint.Close() })
	if err := endpoint.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := checkReadiness(ctx, endpoint, "disc:///"); err == nil {
		t.Fatal("discovery target without a service was accepted")
	}
	if err := checkReadiness(canceled, endpoint, endpoint.Addr().String()); err == nil {
		t.Fatal("health check ran with a canceled context")
	}
}
