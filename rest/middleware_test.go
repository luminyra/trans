package rest_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans/rest"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	health "google.golang.org/grpc/health/grpc_health_v1"
)

type healthService struct {
	health.UnimplementedHealthServer
}

func (healthService) Check(_ context.Context, in *health.HealthCheckRequest) (*health.HealthCheckResponse, error) {
	if in.GetService() == "panic" {
		panic("handler diagnostic")
	}
	return &health.HealthCheckResponse{Status: health.HealthCheckResponse_SERVING}, nil
}

func TestGatewayChain(t *testing.T) {
	l, _ := resil.NewLimiter(resil.LimiterConfig{Rate: 1, Per: time.Hour, Burst: 3})
	var log bytes.Buffer
	unary, streams := mw.ServerChain(mw.Recover(slog.New(slog.NewJSONHandler(&log, nil))), mw.Limit(l), mw.Authenticate(func(ctx context.Context, value string) (context.Context, error) {
		if value != "Bearer valid" {
			return nil, errors.New("invalid credential")
		}
		return ctx, nil
	}))
	gateway := rest.New(nil, rest.Options{RPC: rpc.Options{UnaryInterceptors: unary, StreamInterceptors: streams}})
	client := health.NewHealthClient(gateway.Conn())
	if err := gateway.Register(rest.Service{Name: "grpc.health.v1.Health", Install: func(r grpc.ServiceRegistrar) { health.RegisterHealthServer(r, healthService{}) }, Bindings: []rest.Binding{
		rest.Unary("GET /health/{service}", client.Check),
	}}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(gateway)
	defer ts.Close()
	for _, tc := range []struct {
		value, path string
		want        int
	}{
		{"", "orders", 401}, {"Bearer valid", "orders", 200}, {"Bearer valid", "panic", 500}, {"Bearer valid", "orders", 429},
	} {
		req, err := http.NewRequestWithContext(t.Context(), "GET", ts.URL+"/health/"+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", tc.value)
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s: %d", tc.path, resp.StatusCode)
		}
	}
	if !strings.Contains(log.String(), "handler diagnostic") {
		t.Fatal(log.String())
	}
}
