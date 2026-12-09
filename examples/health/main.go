// Command health checks an RPC endpoint's aggregate readiness over gRPC.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/luminyra/trans/rpc"
	"google.golang.org/grpc/health/grpc_health_v1"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := run(ctx, "127.0.0.1:0"); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, address string) error {
	endpoint := rpc.NewEndpoint(address, rpc.Options{})
	defer endpoint.Close()
	if err := endpoint.Start(ctx); err != nil {
		return err
	}
	return errors.Join(checkReadiness(ctx, endpoint, endpoint.Addr().String()), endpoint.Shutdown(ctx))
}

func checkReadiness(ctx context.Context, endpoint *rpc.Endpoint, target string) error {
	conn, err := rpc.Dial(target, rpc.ClientOptions{})
	if err != nil {
		return err
	}
	defer conn.Close()
	client := grpc_health_v1.NewHealthClient(conn)
	for _, ready := range []bool{false, true} {
		endpoint.SetReady(ready)
		reply, err := client.Check(ctx, new(grpc_health_v1.HealthCheckRequest))
		if err != nil {
			return err
		}
		fmt.Println(reply.GetStatus())
	}
	return nil
}
