package rest

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// lateHealth is a service whose handlers still work after their call ended,
// such as to write what they have to the database.
type lateHealth struct {
	healthpb.UnimplementedHealthServer
	started  chan struct{}
	finished chan struct{}
}

func (s lateHealth) finish(ctx context.Context) error {
	s.started <- struct{}{}
	<-ctx.Done()
	time.Sleep(time.Second)
	s.finished <- struct{}{}
	return ctx.Err()
}

func (s lateHealth) Check(ctx context.Context, _ *healthpb.HealthCheckRequest) (*healthpb.HealthCheckResponse, error) {
	return nil, s.finish(ctx)
}

func (s lateHealth) Watch(_ *healthpb.HealthCheckRequest, stream grpc.ServerStreamingServer[healthpb.HealthCheckResponse]) error {
	return s.finish(stream.Context())
}

// Shutdown waits for the in-process handlers of requests whose client is
// gone, as GracefulStop does for network calls: the application closes its
// database next.
func TestShutdownWaitsForAbandonedHandlers(t *testing.T) {
	for _, path := range []string{"/check", "/watch"} {
		t.Run(path, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				impl := lateHealth{started: make(chan struct{}, 1), finished: make(chan struct{}, 1)}
				g := New(nil, Options{})
				client := healthpb.NewHealthClient(g.Conn())
				if err := g.Register(Service{Name: "grpc.health.v1.Health",
					Install:  func(s grpc.ServiceRegistrar) { healthpb.RegisterHealthServer(s, impl) },
					Bindings: []Binding{Unary("GET /check", client.Check), ServerStream("GET /watch", client.Watch)},
				}); err != nil {
					t.Fatal(err)
				}
				ctx, leave := context.WithCancel(t.Context())
				served := make(chan struct{})
				go func() {
					g.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(ctx, "GET", path, nil))
					close(served)
				}()
				<-impl.started
				leave()
				<-served

				short, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				if err := g.Shutdown(short); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Shutdown with a handler running: %v", err)
				}
				if err := g.Shutdown(t.Context()); err != nil {
					t.Error(err)
				}
				select {
				case <-impl.finished:
				default:
					t.Error("Shutdown returned while the handler was running")
					<-impl.finished
				}
			})
		})
	}
}

// A stream that the application itself keeps open through Conn has a caller
// that ends it; Shutdown does not wait for it.
func TestShutdownLeavesLiveCallsOfConn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		impl := lateHealth{started: make(chan struct{}, 1), finished: make(chan struct{}, 1)}
		g := New(nil, Options{})
		if err := g.Register(Service{Name: "grpc.health.v1.Health",
			Install:  func(s grpc.ServiceRegistrar) { healthpb.RegisterHealthServer(s, impl) },
			Bindings: []Binding{Unary("GET /check", healthpb.NewHealthClient(g.Conn()).Check)},
		}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		if _, err := healthpb.NewHealthClient(g.Conn()).Watch(ctx, &healthpb.HealthCheckRequest{}); err != nil {
			t.Fatal(err)
		}
		<-impl.started
		start := time.Now()
		if err := g.Shutdown(t.Context()); err != nil || time.Since(start) != 0 {
			t.Errorf("Shutdown after %v: %v", time.Since(start), err)
		}
		cancel()
		<-impl.finished
	})
}
