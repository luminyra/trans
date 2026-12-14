package i18n_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing/fstest"

	"github.com/luminyra/errs"
	"github.com/luminyra/glot"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rest"
	"github.com/luminyra/trans/rpc"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func ExampleMessages() {
	const shop trans.Domain = "shop.example.com"
	errNoOrder := shop.Error(trans.NotFound, "ORDER_NOT_FOUND", "Order not found.", "id")
	errClosed := shop.Error(trans.FailedPrecondition, "ORDER_CLOSED", "Order is closed.")
	apiErrors := []error{errNoOrder, errClosed}

	// The translations the application ships, one file per language.
	bundle, err := glot.Load(glot.Options{NoBuiltin: true}, fstest.MapFS{
		"en.json": {Data: []byte(`{
			"shop.example.com/ORDER_NOT_FOUND": "Order {id} was not found.",
			"shop.example.com/ORDER_CLOSED": "Order is closed."
		}`)},
		"zh-CN.json": {Data: []byte(`{
			"shop.example.com/ORDER_NOT_FOUND": "没有订单 {id}",
			"shop.example.com/ORDER_CLOSED": "订单已关闭"
		}`)},
	})
	if err != nil {
		panic(err)
	}
	// In a test, t.Error(err) on a non-nil result. Here nil means every
	// message is translated and every placeholder is supplied.
	fmt.Println(bundle.Require(trans.Messages(apiErrors...)))

	// A zh-CN file that lacks ORDER_CLOSED fails the same check.
	partial, err := glot.Load(glot.Options{NoBuiltin: true}, fstest.MapFS{
		"en.json": {Data: []byte(`{
			"shop.example.com/ORDER_NOT_FOUND": "Order {id} was not found.",
			"shop.example.com/ORDER_CLOSED": "Order is closed."
		}`)},
		"zh-CN.json": {Data: []byte(`{"shop.example.com/ORDER_NOT_FOUND": "没有订单 {id}"}`)},
	})
	if err != nil {
		panic(err)
	}
	fmt.Println(partial.Require(trans.Messages(apiErrors...)))
	// Output:
	// <nil>
	// glot: 1 translation issues
	// zh-CN: shop.example.com/ORDER_CLOSED: missing
}

// Translate errors with one glot bundle: the RPCs and the gateway take it
// through rpc.Options, and plain HTTP handlers through trans.Localize.
func ExampleOptions_translator() {
	bundle, err := glot.Load(glot.Options{Default: "en"}, fstest.MapFS{
		"en.json":    {Data: []byte(`{"shop.example.com/ORDER_NOT_FOUND": "Order {id} was not found."}`)},
		"zh-CN.json": {Data: []byte(`{"shop.example.com/ORDER_NOT_FOUND": "没有订单 {id}"}`)},
	})
	if err != nil {
		panic(err)
	}

	// The reason of a missing order, declared once so that Messages and the
	// Problem Details type agree on it.
	reason := trans.Reason("shop.example.com", "ORDER_NOT_FOUND")

	// The gateway's RPCs answer in the language of each request. This service
	// has one method, whose error carries the business reason.
	gw := rest.New(nil, rest.Options{RPC: rpc.Options{Translator: bundle}})
	orders := &grpc.ServiceDesc{
		ServiceName: "grpc.health.v1.Health",
		HandlerType: (*healthpb.HealthServer)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Check",
			Handler: func(_ any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				var req healthpb.HealthCheckRequest
				if err := dec(&req); err != nil {
					return nil, err
				}
				check := func(_ context.Context, in any) (any, error) {
					return nil, errs.New("order lookup found no row", trans.Status(trans.NotFound),
						errs.Public.Attr("order not found"), reason, trans.Params("id", in.(*healthpb.HealthCheckRequest).GetService()))
				}
				if interceptor == nil {
					return check(ctx, &req)
				}
				// The interceptors, which translate the error, run around the method.
				return interceptor(ctx, &req, &grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"}, check)
			},
		}},
	}
	client := healthpb.NewHealthClient(gw.Conn())
	err = gw.Register(rest.Service{
		Name:     "grpc.health.v1.Health",
		Install:  func(s grpc.ServiceRegistrar) { s.RegisterService(orders, nil) },
		Bindings: []rest.Binding{rest.Unary("GET /v1/health/{service}", client.Check)},
	})
	if err != nil {
		panic(err)
	}
	w := httptest.NewRecorder()
	r := httptest.NewRequest("GET", "/v1/health/42", nil)
	r.Header.Set("Accept-Language", "zh-CN")
	gw.ServeHTTP(w, r)
	fmt.Print(w.Code, " ", w.Body.String())

	// A plain HTTP handler is translated by trans.Localize, which uses the
	// same bundle for the request's Accept-Language.
	api := http.NewServeMux()
	api.Handle("GET /v1/orders/{id}", trans.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		return errs.New("order lookup found no row", trans.Status(trans.NotFound),
			errs.Public.Attr("order not found"), reason, trans.Params("id", r.PathValue("id")))
	}))
	handler := trans.Localize(bundle)(api)
	w = httptest.NewRecorder()
	r = httptest.NewRequest("GET", "/v1/orders/42", nil)
	r.Header.Set("Accept-Language", "zh-CN")
	handler.ServeHTTP(w, r)
	fmt.Print(w.Code, " ", w.Body.String())
	// Output:
	// 404 {"type":"https://shop.example.com/problems/order-not-found","title":"Not Found","status":404,"detail":"没有订单 42","code":"NOT_FOUND","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"ORDER_NOT_FOUND","domain":"shop.example.com"}]}
	// 404 {"type":"https://shop.example.com/problems/order-not-found","title":"Not Found","status":404,"detail":"没有订单 42","code":"NOT_FOUND","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"ORDER_NOT_FOUND","domain":"shop.example.com"}]}
}
