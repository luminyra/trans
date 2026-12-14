package trans_test

import (
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans"
)

func ExampleGuard() {
	guard, err := trans.NewGuard(trans.GuardConfig{Ports: []uint16{80, 443}})
	if err != nil {
		panic(err)
	}
	// A client for webhooks to URLs that tenants register.
	client := guard.Client(nil)
	client.Timeout = 10 * time.Second
	client.Transport = trans.ChainClient(client.Transport, trans.ClientRetry(resil.Retry{Attempts: 3}))

	// Reject a URL early, when it is registered.
	for _, raw := range []string{"https://hooks.example.com/orders", "http://169.254.169.254/latest/meta-data/", "https://example.com:6379/"} {
		u, _ := url.Parse(raw)
		fmt.Println(guard.CheckURL(u))
	}

	// The dialer checks every connection, whatever the URL said.
	_, err = client.Get("http://localhost:6379/")
	fmt.Println(errors.Is(err, trans.ErrBlocked))
	// Output:
	// <nil>
	// trans: destination http://169.254.169.254/latest/meta-data/ blocked: 169.254.169.254 is link-local
	// trans: destination https://example.com:6379/ blocked: port 6379 is not allowed
	// true
}
