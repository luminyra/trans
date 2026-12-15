package rpc

import (
	"context"
	"crypto/tls"
	"errors"
	"net/url"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/disc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

type watchDirectory func(context.Context, string, func([]disc.Instance)) error

func (f watchDirectory) Watch(ctx context.Context, service string, update func([]disc.Instance)) error {
	return f(ctx, service, update)
}

type captureState struct {
	resolver.ClientConn
	failures []error
	state    resolver.State
}

func (c *captureState) UpdateState(s resolver.State) error { c.state = s; return nil }
func (c *captureState) ReportError(e error)                { c.failures = append(c.failures, e) }

func TestDirectoryWatchRetryAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := time.Now()
		var calls int
		stopped := false
		failed := errors.New("offline")
		b := directoryBuilder{watchDirectory(func(ctx context.Context, service string, update func([]disc.Instance)) error {
			calls++
			if calls == 1 {
				return failed
			}
			if calls == 2 {
				return nil
			}
			if service != "orders.v1.OrderService" {
				t.Errorf("service = %q", service)
			}
			update([]disc.Instance{{Addr: "orders:9090", Meta: map[string]string{"zone": "east"}}})
			<-ctx.Done()
			stopped = true
			return ctx.Err()
		})}
		cc := new(captureState)
		r, err := b.Build(resolver.Target{URL: url.URL{Scheme: b.Scheme(), Path: "/orders.v1.OrderService"}}, cc, resolver.BuildOptions{})
		if err != nil {
			t.Fatal(err)
		}
		r.ResolveNow(resolver.ResolveNowOptions{})
		time.Sleep(300 * time.Millisecond)
		synctest.Wait()
		if calls != 3 || !time.Now().Equal(started.Add(300*time.Millisecond)) || len(cc.failures) != 1 || cc.failures[0] != failed {
			t.Fatalf("calls=%d errors=%v", calls, cc.failures)
		}
		addr := cc.state.Endpoints[0].Addresses[0]
		if zone, ok := InstanceMetadata(addr, "zone"); !ok || zone != "east" || addr.Addr != "orders:9090" || addr.Attributes.Value("zone") != nil {
			t.Fatal(addr)
		}
		r.Close()
		if !stopped {
			t.Fatal("Close returned before Watch stopped")
		}

		retrying := directoryBuilder{watchDirectory(func(context.Context, string, func([]disc.Instance)) error { return failed })}
		r, _ = retrying.Build(resolver.Target{}, cc, resolver.BuildOptions{})
		synctest.Wait()
		r.Close()
	})
}

func TestDialOptions(t *testing.T) {
	for _, target := range []string{"disc:///orders.v1.OrderService", "disc:///", "disc://invalid/path"} {
		if _, err := Dial(target, ClientOptions{}); err == nil {
			t.Errorf("accepted %q", target)
		}
	}
	if resolver.Get("disc") != nil {
		t.Fatal("directory resolver registered globally")
	}
	for _, opts := range []ClientOptions{{}, {TLS: &tls.Config{MinVersion: tls.VersionTLS12}, StatsHandlers: []stats.Handler{&countStats{}}, Balancer: "pick_first"}} {
		conn, err := Dial("dns:///localhost:9090", opts)
		if err != nil {
			t.Fatal(err)
		}
		conn.Close()
	}
	if _, err := Dial("localhost:9090", ClientOptions{Balancer: "missing-policy"}); err == nil {
		t.Error("accepted unknown balancer")
	}
}

func TestDialFollowsInstances(t *testing.T) {
	const service = "grpc.health.v1.Health"
	var directory = disc.NewStatic()
	first := NewEndpoint("127.0.0.1:0", Options{})
	second := NewEndpoint("127.0.0.1:0", Options{})
	for _, e := range []*Endpoint{first, second} {
		if err := e.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { e.Close() })
	}
	first.SetReady(true)
	directory.Set(service, disc.Instance{Addr: first.Addr().String()})
	conn, err := Dial("disc:///"+service, ClientOptions{Discoverer: directory})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := healthpb.NewHealthClient(conn)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	check := func(want healthpb.HealthCheckResponse_ServingStatus, wantCode codes.Code) {
		t.Helper()
		for {
			out, err := client.Check(ctx, &healthpb.HealthCheckRequest{})
			if status.Code(err) == wantCode && (err != nil || out.Status == want) {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("last health = %v, %v", out, err)
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	check(healthpb.HealthCheckResponse_SERVING, codes.OK)
	directory.Set(service, disc.Instance{Addr: second.Addr().String()})
	check(healthpb.HealthCheckResponse_NOT_SERVING, codes.OK)
	directory.Set(service)
	check(0, codes.Unavailable)
	directory.Set(service, disc.Instance{Addr: first.Addr().String()})
	check(healthpb.HealthCheckResponse_SERVING, codes.OK)
}

type countStats struct{}

func (*countStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (*countStats) HandleRPC(context.Context, stats.RPCStats)                         {}
func (*countStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (*countStats) HandleConn(context.Context, stats.ConnStats)                       {}
