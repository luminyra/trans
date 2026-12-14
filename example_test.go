package trans_test

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/resil"
	"github.com/luminyra/trans"
)

func ExampleHandlerFunc() {
	type lookup struct {
		ID string `json:"id"`
	}
	missing := trans.Reason("orders.example.com", "ORDER_NOT_FOUND")
	mux := http.NewServeMux()
	mux.Handle("POST /orders:lookup", trans.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		var request lookup
		if err := trans.ReadJSON(r, &request); err != nil {
			return err
		}
		if request.ID != "42" {
			return errs.New("order lookup found no row", trans.Status(trans.NotFound),
				errs.Public.Attr("order not found"), missing)
		}
		return trans.WriteJSON(w, http.StatusOK, request)
	}))

	for _, body := range []string{`{"id":"42"}`, `{"id":"43"}`} {
		r := httptest.NewRequest("POST", "/orders:lookup", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		fmt.Println(w.Code, w.Header().Get("Content-Type"), strings.TrimSpace(w.Body.String()))
	}
	// Output:
	// 200 application/json {"id":"42"}
	// 404 application/problem+json {"type":"https://orders.example.com/problems/order-not-found","title":"Not Found","status":404,"detail":"order not found","code":"NOT_FOUND","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"ORDER_NOT_FOUND","domain":"orders.example.com"}]}
}

func ExampleCORS() {
	api := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	handler := trans.Chain(api, trans.CORS(trans.CORSConfig{
		AllowedOrigins: []string{"https://app.example.com", "https://*.preview.example.com"},
		AllowedHeaders: []string{"Content-Type", "Authorization"},
	}))

	r := httptest.NewRequest("OPTIONS", "/v1/orders", nil)
	r.Header.Set("Origin", "https://pr-7.preview.example.com")
	r.Header.Set("Access-Control-Request-Method", "POST")
	r.Header.Set("Access-Control-Request-Headers", "authorization")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	fmt.Println(w.Code, w.Header().Get("Access-Control-Allow-Origin"), w.Header().Get("Access-Control-Allow-Methods"))

	r = httptest.NewRequest("GET", "/v1/orders", nil)
	r.Header.Set("Origin", "https://evil.example")
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, r)
	fmt.Printf("%d %q %s\n", w.Code, w.Header().Get("Access-Control-Allow-Origin"), w.Body)
	// Output:
	// 204 https://pr-7.preview.example.com GET, HEAD, POST
	// 200 "" ok
}

func ExampleChain() {
	// The load balancer in front of the API is the only trusted proxy.
	balancer := netip.MustParsePrefix("10.0.0.0/8")
	// Each client may start one request an hour, and none waits for a token.
	limits, err := resil.NewKeyedLimiter(resil.LimiterConfig{Rate: 1, Per: time.Hour, Burst: 1}, 10000)
	if err != nil {
		panic(err)
	}
	// One request runs at a time, and a second one is turned away at once.
	slots, err := resil.NewBulkhead(resil.BulkheadConfig{MaxConcurrent: 1})
	if err != nil {
		panic(err)
	}
	api := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, "hello ", trans.RemoteIP(r))
	})
	// The first middleware is the outermost. TrustProxies comes first, so the
	// limiter keys on the client's address rather than on the balancer's.
	handler := trans.Chain(api,
		trans.TrustProxies(balancer),
		trans.LimitKeyed(limits, nil),
		trans.Bulkhead(slots),
		trans.Timeout(5*time.Second),
	)

	for _, forwarded := range []string{"203.0.113.7", "203.0.113.7", "198.51.100.9"} {
		r := httptest.NewRequest("GET", "/v1/orders", nil)
		r.RemoteAddr = "10.0.0.2:4433"
		r.Header.Set("X-Forwarded-For", forwarded)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		fmt.Println(w.Code, strings.TrimSpace(w.Body.String()))
	}
	// Output:
	// 200 hello 203.0.113.7
	// 429 {"title":"Too Many Requests","status":429,"detail":"Too Many Requests","code":"RESOURCE_EXHAUSTED"}
	// 200 hello 198.51.100.9
}

func ExampleChainClient() {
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
	get := func(client *http.Client, target string, hits *atomic.Int32) {
		status := "error"
		resp, err := client.Get(target)
		if err == nil {
			status = fmt.Sprint(resp.StatusCode)
			resp.Body.Close()
		}
		fmt.Println("hits:", hits.Swap(0), "status:", status, "open:", errors.Is(err, resil.ErrOpen), "timeout:", errors.Is(err, resil.ErrTimeout))
	}

	// Retry outside the breaker: every attempt is a failure the breaker counts,
	// and the rejection of an open breaker ends the retries at once.
	get(&http.Client{Transport: trans.ChainClient(nil,
		trans.ClientRetry(retry), trans.ClientBreaker(breaker), trans.ClientTimeout(time.Second))}, down.URL, &downHits)

	// Breaker outside the retry: one call, however many attempts it took, is
	// one failure. The breaker opens after two failed calls, six attempts.
	breakerOuter := &http.Client{Transport: trans.ChainClient(nil,
		trans.ClientBreaker(breaker), trans.ClientRetry(retry), trans.ClientTimeout(time.Second))}
	get(breakerOuter, down.URL, &downHits)
	get(breakerOuter, down.URL, &downHits)
	get(breakerOuter, down.URL, &downHits)

	// Timeout inside the retry bounds each attempt, so every attempt runs.
	get(&http.Client{Transport: trans.ChainClient(nil,
		trans.ClientRetry(retry), trans.ClientTimeout(20*time.Millisecond))}, slow.URL, &slowHits)

	// Timeout outside the retry bounds the whole call, so the time runs out
	// during the first attempt and no retry starts.
	get(&http.Client{Transport: trans.ChainClient(nil,
		trans.ClientTimeout(20*time.Millisecond), trans.ClientRetry(retry))}, slow.URL, &slowHits)
	// Output:
	// hits: 2 status: error open: true timeout: false
	// hits: 3 status: 503 open: false timeout: false
	// hits: 3 status: 503 open: false timeout: false
	// hits: 0 status: error open: true timeout: false
	// hits: 3 status: error open: false timeout: true
	// hits: 1 status: error open: false timeout: true
}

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
