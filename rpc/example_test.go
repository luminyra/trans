package rpc_test

import (
	"fmt"
	"time"

	"github.com/luminyra/disc"
	"github.com/luminyra/resil"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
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
