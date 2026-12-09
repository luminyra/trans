package rpc_test

import (
	"fmt"
	"time"

	"github.com/luminyra/disc"
	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc/codes"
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
