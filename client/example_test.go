package client_test

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans/client"
)

func ExampleChain() {
	// A dependency that is down answers 503 to every request.
	var downHits atomic.Int32
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		downHits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer down.Close()
	// A dependency that never answers; each request waits until its client gives up.
	var slowHits atomic.Int32
	slow := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		slowHits.Add(1)
		<-r.Context().Done()
	}))
	defer slow.Close()

	retry := resil.Retry{Attempts: 3, Delay: time.Millisecond}
	breaker := resil.BreakerConfig{Failures: 2, Cooldown: time.Hour}
	// get makes one call and reports the server hits it caused and what came back.
	get := func(c *http.Client, target string, hits *atomic.Int32) {
		status := "error"
		resp, err := c.Get(target)
		if err == nil {
			status = fmt.Sprint(resp.StatusCode)
			resp.Body.Close()
		}
		fmt.Println("hits:", hits.Swap(0), "status:", status, "open:", errors.Is(err, resil.ErrOpen), "timeout:", errors.Is(err, resil.ErrTimeout))
	}

	// Retry outside the breaker: every attempt is a failure the breaker counts,
	// and the rejection of an open breaker ends the retries at once.
	get(&http.Client{Transport: client.Chain(nil,
		client.Retry(retry), client.Breaker(breaker), client.Timeout(time.Second))}, down.URL, &downHits)

	// Breaker outside the retry: one call, however many attempts it took, is
	// one failure. The breaker opens after two failed calls, six attempts.
	breakerOuter := &http.Client{Transport: client.Chain(nil,
		client.Breaker(breaker), client.Retry(retry), client.Timeout(time.Second))}
	get(breakerOuter, down.URL, &downHits)
	get(breakerOuter, down.URL, &downHits)
	get(breakerOuter, down.URL, &downHits)

	// Timeout inside the retry bounds each attempt, so every attempt runs.
	get(&http.Client{Transport: client.Chain(nil,
		client.Retry(retry), client.Timeout(20*time.Millisecond))}, slow.URL, &slowHits)

	// Timeout outside the retry bounds the whole call, so the time runs out
	// during the first attempt and no retry starts.
	get(&http.Client{Transport: client.Chain(nil,
		client.Timeout(20*time.Millisecond), client.Retry(retry))}, slow.URL, &slowHits)
	// Output:
	// hits: 2 status: error open: true timeout: false
	// hits: 3 status: 503 open: false timeout: false
	// hits: 3 status: 503 open: false timeout: false
	// hits: 0 status: error open: true timeout: false
	// hits: 3 status: error open: false timeout: true
	// hits: 1 status: error open: false timeout: true
}

func ExampleGuard() {
	guard, err := client.NewGuard(client.GuardConfig{Ports: []uint16{80, 443}})
	if err != nil {
		panic(err)
	}
	// A client for webhooks to URLs that tenants register.
	webhooks := guard.Client(nil)
	webhooks.Timeout = 10 * time.Second
	webhooks.Transport = client.Chain(webhooks.Transport, client.Retry(resil.Retry{Attempts: 3}))

	// Reject a URL early, when it is registered.
	for _, raw := range []string{"https://hooks.example.com/orders", "http://169.254.169.254/latest/meta-data/", "https://example.com:6379/"} {
		u, _ := url.Parse(raw)
		fmt.Println(guard.CheckURL(u))
	}

	// The dialer checks every connection, whatever the URL said.
	_, err = webhooks.Get("http://localhost:6379/")
	fmt.Println(errors.Is(err, client.ErrBlocked))
	// Output:
	// <nil>
	// trans: destination http://169.254.169.254/latest/meta-data/ blocked: 169.254.169.254 is link-local
	// trans: destination https://example.com:6379/ blocked: port 6379 is not allowed
	// true
}
