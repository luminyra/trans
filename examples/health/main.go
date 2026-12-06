// Command health checks OrderService through the standard gRPC health service over
// HTTP/JSON, calling the implementation in-process, and then shuts the
// gateway and the gRPC server down in order.
package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/luminyra/trans"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func main() {
	// The example registers the health service itself, so it uses a plain
	// grpc.Server rather than an Endpoint, which serves its own. Options
	// leaves Conn nil, so browser calls reach the implementation in-process.
	opts := trans.Options{UnaryTimeout: 5 * time.Second}
	server := grpc.NewServer(opts.ServerOptions()...)
	gw := trans.NewGateway(server, opts)

	impl := health.NewServer()
	impl.SetServingStatus("orders.v1.OrderService", healthpb.HealthCheckResponse_SERVING)
	client := healthpb.NewHealthClient(gw.Conn())
	if err := gw.Register(trans.Service{
		Name:     "grpc.health.v1.Health",
		Install:  func(s grpc.ServiceRegistrar) { healthpb.RegisterHealthServer(s, impl) },
		Bindings: []trans.Binding{trans.Unary("GET /v1/health/{service}", client.Check)},
	}); err != nil {
		log.Fatal(err)
	}

	// httptest keeps the example self-contained: it picks a free port and
	// the program exits after two requests. A service uses http.Server.
	web := httptest.NewServer(gw)
	for _, path := range []string{"/v1/health/orders.v1.OrderService", "/v1/health/missing"} {
		res, err := http.Get(web.URL + path)
		if err != nil {
			log.Fatal(err)
		}
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("GET %s -> %d %s\n", path, res.StatusCode, bytes.TrimSpace(body))
	}

	// Reject new browser requests and wait for those in progress, then stop
	// the HTTP and gRPC servers.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := gw.Shutdown(ctx); err != nil {
		log.Fatal(err)
	}
	web.Close()
	server.GracefulStop()
}
