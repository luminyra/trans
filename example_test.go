package trans_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/luminyra/errs"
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
