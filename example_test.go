package trans_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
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

// Declare the canonical code of each of the application's own error codes
// once, and pass the function to mw.MapErrors or call it before WriteError.
func ExampleDomain_MapCodes() {
	const orders trans.Domain = "orders.example.com"
	toPublic := orders.MapCodes(map[string]trans.Code{
		"ORDER_NOT_FOUND": trans.NotFound,
		"ORDER_CLOSED":    trans.FailedPrecondition,
	})

	err := errs.New("no rows in orders_v2", errs.Code.Attr("ORDER_NOT_FOUND"), errs.Public.Attr("No such order."))
	p := trans.Public(toPublic(err))
	fmt.Println(p.Status, p.Reason, p.Message)

	// Without a public message, the client gets the standard text.
	p = trans.Public(toPublic(errs.New("row 7 is locked", errs.Code.Attr("ORDER_CLOSED"))))
	fmt.Println(p.Status, p.Reason, p.Message)
	// Output:
	// 404 ORDER_NOT_FOUND No such order.
	// 400 ORDER_CLOSED Bad Request
}
