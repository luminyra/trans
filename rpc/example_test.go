package rpc_test

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/luminyra/disc"
	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

// Share a connection to a downstream service and close it during shutdown.
func ExampleDial() {
	directory := disc.NewStatic(disc.Instance{Service: "inventory.v1.InventoryService", Addr: "inventory:9090"})
	unary, stream := mw.ClientChain(mw.PropagateOutgoing(), mw.Timeout(5*time.Second),
		mw.Retry(resil.Retry{}), mw.Breaker(resil.BreakerConfig{}))
	conn, err := rpc.Dial("disc:///inventory.v1.InventoryService", rpc.ClientOptions{
		Discoverer: directory, UnaryInterceptors: unary, StreamInterceptors: stream,
	})
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	fmt.Println(conn.Target())
	// Output: disc:///inventory.v1.InventoryService
}

// Convert a gRPC error explicitly before rendering a custom HTTP response.
func ExampleHTTPProblem() {
	err := status.Error(codes.NotFound, "order not found")
	problem, detailsErr := rpc.HTTPProblem(err)
	if detailsErr != nil {
		problem = trans.Public(errs.New("detail encoding failed", trans.Status(trans.Internal)))
	}
	if problem != nil {
		fmt.Println(problem.Status, problem.Message)
	}
	// Output: 404 order not found
}

// Build a service's SDK: one connection, which uses TLS unless the
// configuration says otherwise, and clients that send the caller's key.
func ExampleWithDefaultKey() {
	var cfg struct {
		Address, Key string
		Insecure     bool
	}
	cfg.Address, cfg.Key = "orders.internal:9090", "ok_example"

	conn, err := rpc.DialTLS(cfg.Address, cfg.Insecure, rpc.ClientOptions{TrustStatus: true})
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	// Calls carry the key, or a user's token within WithBearer.
	orders := healthpb.NewHealthClient(rpc.WithDefaultKey(conn, cfg.Key))
	// Calls carry the key, whatever their context says.
	admin := healthpb.NewHealthClient(rpc.WithKey(conn, cfg.Key))

	ctx := rpc.WithBearer(context.Background(), "the user's access token")
	_, _, _ = orders, admin, ctx // orders.Check(ctx, ...) is the user's call
}

// Refuse the calls of a client that lacks its key before they are made.
func ExampleWithContext() {
	errNoAdminKey := errors.New("orders: Admin needs ClientConfig.AdminKey")
	adminKey := ""

	conn, err := rpc.DialTLS("orders.internal:9090", false, rpc.ClientOptions{})
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	admin := healthpb.NewHealthClient(rpc.WithContext(conn, func(ctx context.Context) (context.Context, error) {
		if adminKey == "" {
			return ctx, errNoAdminKey
		}
		return rpc.WithBearer(ctx, adminKey), nil
	}))
	_, err = admin.Check(context.Background(), &healthpb.HealthCheckRequest{})
	fmt.Println(err)
	// Output: orders: Admin needs ClientConfig.AdminKey
}
