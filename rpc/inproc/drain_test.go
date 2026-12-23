package inproc_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/inproc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

// slowHealth has handlers that need a second after their call has ended.
type slowHealth struct {
	healthpb.UnimplementedHealthServer
	started chan struct{}
}

func (s slowHealth) Check(ctx context.Context, _ *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	close(s.started)
	<-ctx.Done()
	time.Sleep(time.Second)
	return nil, ctx.Err()
}

func (s slowHealth) Watch(_ *healthpb.HealthCheckRequest, stream grpc.ServerStreamingServer[healthpb.HealthCheckResponse]) error {
	_, err := s.Check(stream.Context(), nil)
	return err
}

func TestDrain(t *testing.T) {
	calls := map[string]func(context.Context, healthpb.HealthClient) error{
		"unary": func(ctx context.Context, c healthpb.HealthClient) error {
			_, err := c.Check(ctx, &healthpb.HealthCheckRequest{})
			return err
		},
		"stream": func(ctx context.Context, c healthpb.HealthClient) error {
			stream, err := c.Watch(ctx, &healthpb.HealthCheckRequest{})
			if err != nil {
				return err
			}
			_, err = stream.Recv()
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				conn := inproc.NewConn(rpc.Options{})
				started := make(chan struct{})
				healthpb.RegisterHealthServer(conn, slowHealth{started: started})
				ctx, leave := context.WithCancel(t.Context())
				result := make(chan error, 1)
				go func() { result <- call(ctx, healthpb.NewHealthClient(conn)) }()
				<-started
				if err := conn.Drain(t.Context()); err != nil {
					t.Errorf("Drain with a live caller: %v", err)
				}
				start := time.Now()
				leave()
				if err := <-result; status.Code(err) != codes.Canceled || time.Since(start) != 0 {
					t.Errorf("the caller waited %v: %v", time.Since(start), err)
				}
				short, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				if err := conn.Drain(short); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Drain = %v before the handler returned", err)
				}
				if err := conn.Drain(t.Context()); err != nil || time.Since(start) != time.Second {
					t.Errorf("Drain after %v: %v", time.Since(start), err)
				}
			})
		})
	}
}
