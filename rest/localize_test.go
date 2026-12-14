package rest

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
)

// dictionary is a Translator for "zh" with {name} parameters. Its twice keys
// would show a second translation.
type dictionary map[string]string

func (d dictionary) Translate(language, key string, params map[string]any) (string, bool) {
	text, ok := d[key]
	if !ok || !strings.HasPrefix(language, "zh") {
		return "", false
	}
	for name, v := range params {
		text = strings.ReplaceAll(text, "{"+name+"}", fmt.Sprint(v))
	}
	return text, !strings.Contains(text, "{")
}

const ordersUnary = "/localize.Orders/Get"

var errNoOrder = trans.Domain("shop.example.com").Error(trans.NotFound, "ORDER_NOT_FOUND", "Order not found.")

// ordersDesc validates its request as signupDesc does, and fails a valid one
// with a business error.
var ordersDesc = grpc.ServiceDesc{
	ServiceName: "localize.Orders",
	HandlerType: (*any)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Get",
		Handler: func(srv any, ctx context.Context, decode func(any) error, intercept grpc.UnaryServerInterceptor) (any, error) {
			msg := new(signupMessage)
			if err := decode(msg); err != nil {
				return nil, err
			}
			return intercept(ctx, msg, &grpc.UnaryServerInfo{Server: srv, FullMethod: ordersUnary}, func(context.Context, any) (any, error) {
				return nil, errs.Wrap(errNoOrder, "load order", trans.Params("id", 7))
			})
		},
	}},
}

func TestLocalizedGateway(t *testing.T) {
	server := dictionary{
		"veto/REQUIRED":                    "为必填项",
		"veto/EMAIL":                       "必须是邮箱",
		"shop.example.com/ORDER_NOT_FOUND": "没有订单 {id}",
	}
	// The gateway's translator differs, to show which one answered.
	edge := dictionary{
		"veto/REQUIRED":                    "网关",
		"shop.example.com/ORDER_NOT_FOUND": "网关没有订单",
		"trans/NOT_FOUND":                  "不存在",
		"trans/HTTP_405":                   "方法不支持",
		"trans/INVALID_ARGUMENT":           "请求无效",
	}
	unary, stream := mw.ServerChain(mw.Localize(server))
	options := rpc.Options{UnaryInterceptors: unary, StreamInterceptors: stream}

	endpoint := rpc.NewEndpoint("127.0.0.1:0", options)
	t.Cleanup(func() { _ = endpoint.Close() })
	inProcess := Mount(endpoint, Options{})

	register := func(gateway *Gateway, install func(grpc.ServiceRegistrar)) {
		t.Helper()
		if err := gateway.Register(Service{
			Name: ordersDesc.ServiceName, Install: install,
			Bindings: []Binding{
				Unary("POST /orders", func(ctx context.Context, req *structpb.Struct, opts ...grpc.CallOption) (*emptypb.Empty, error) {
					out := new(emptypb.Empty)
					return out, gateway.Conn().Invoke(ctx, ordersUnary, req, out, opts...)
				}, Body("*")),
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	register(inProcess, func(s grpc.ServiceRegistrar) { s.RegisterService(&ordersDesc, struct{}{}) })

	if err := endpoint.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(endpoint.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	remote := New(nil, Options{Conn: conn})
	register(remote, nil)

	type violation struct {
		Field       string `json:"field"`
		Description string `json:"description"`
		Reason      string `json:"reason"`
	}
	type problem struct {
		Status  int    `json:"status"`
		Detail  string `json:"detail"`
		Details []struct {
			FieldViolations []violation `json:"fieldViolations"`
		} `json:"details"`
	}
	do := func(h http.Handler, method, body, language string) (problem, http.Header) {
		t.Helper()
		r := httptest.NewRequestWithContext(t.Context(), method, "/orders", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		if language != "" {
			r.Header.Set("Accept-Language", language)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var p problem
		if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
			t.Fatal(err, w.Body)
		}
		return p, w.Header()
	}

	for name, gateway := range map[string]*Gateway{"in-process": inProcess, "remote": remote} {
		for wrap, h := range map[string]http.Handler{"rpc only": gateway, "with trans.Localize": trans.Localize(edge)(gateway)} {
			t.Run(name+" "+wrap, func(t *testing.T) {
				p, _ := do(h, "POST", `{"email":"ada@"}`, "zh-CN,zh;q=0.9")
				if p.Status != 400 || p.Detail != "name 为必填项; email 必须是邮箱" || len(p.Details) != 1 {
					t.Fatalf("validation: %+v", p)
				}
				want := []violation{{"name", "为必填项", "REQUIRED"}, {"email", "必须是邮箱", "EMAIL"}}
				if got := p.Details[0].FieldViolations; len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
					t.Errorf("violations %+v", got)
				}
				p, _ = do(h, "POST", `{"name":"Ada","email":"ada@example.com"}`, "zh")
				if p.Status != 404 || p.Detail != "没有订单 7" {
					t.Errorf("business error: %+v", p)
				}
				p, _ = do(h, "POST", `{}`, "en")
				if p.Detail != "name is required; email must be an email address" {
					t.Errorf("english: %+v", p)
				}
				// A value metadata cannot carry is not forwarded, and does
				// not fail the request.
				p, _ = do(h, "POST", `{}`, "zh-\xff")
				if p.Status != 400 || !strings.HasPrefix(p.Detail, "name ") {
					t.Errorf("unprintable header: %+v", p)
				}
			})
		}
	}

	// The gateway's own errors are translated by the HTTP middleware.
	h := trans.Localize(edge)(inProcess)
	if p, header := do(h, "DELETE", "", "zh"); p.Status != 405 || p.Detail != "方法不支持" || header.Get("Vary") != "Accept-Language" {
		t.Errorf("routing error: %+v %v", p, header)
	}
}

func BenchmarkOutgoingLanguage(b *testing.B) {
	for name, language := range map[string]string{"none": "", "browser": "zh-CN,zh;q=0.9,en;q=0.8"} {
		b.Run(name, func(b *testing.B) {
			r := httptest.NewRequest("GET", "/", nil)
			if language != "" {
				r.Header.Set("Accept-Language", language)
			}
			b.ReportAllocs()
			for b.Loop() {
				outgoingContext(context.Background(), r, defaultForwardKeys, nil)
			}
		})
	}
}

// One setting translates gRPC errors and the gateway's own, for Mount and
// for Server.
func TestGatewayTranslator(t *testing.T) {
	translator := dictionary{
		"veto/REQUIRED":            "为必填项",
		"veto/EMAIL":               "必须是邮箱",
		"trans/NOT_FOUND":          "不存在",
		"trans/RESOURCE_EXHAUSTED": "太频繁",
	}
	serve := func(h http.Handler, method, path, body string) (string, http.Header) {
		t.Helper()
		r := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Accept-Language", "zh")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var p struct {
			Detail string `json:"detail"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
			t.Fatal(err, w.Body)
		}
		return p.Detail, w.Header()
	}
	register := func(gateway *Gateway) {
		t.Helper()
		if err := gateway.Register(Service{
			Name:    ordersDesc.ServiceName,
			Install: func(s grpc.ServiceRegistrar) { s.RegisterService(&ordersDesc, struct{}{}) },
			Bindings: []Binding{
				Unary("POST /orders", func(ctx context.Context, req *structpb.Struct, opts ...grpc.CallOption) (*emptypb.Empty, error) {
					out := new(emptypb.Empty)
					return out, gateway.Conn().Invoke(ctx, ordersUnary, req, out, opts...)
				}, Body("*")),
			},
		}); err != nil {
			t.Fatal(err)
		}
	}
	endpoint := rpc.NewEndpoint("127.0.0.1:0", rpc.Options{Translator: translator})
	t.Cleanup(func() { _ = endpoint.Close() })
	mounted := Mount(endpoint, Options{})
	register(mounted)

	server := NewServer(ServerOptions{
		GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0", Translator: translator,
		Handlers: map[string]http.Handler{"GET /own": trans.HandlerFunc(func(http.ResponseWriter, *http.Request) error {
			return newHTTPStatusError(http.StatusTooManyRequests)
		})},
	})
	t.Cleanup(func() { _ = server.Close() })
	register(server.Gateway())

	for name, h := range map[string]http.Handler{"Mount": mounted, "Server": server.http.Handler} {
		detail, header := serve(h, "POST", "/orders", `{"email":"x"}`)
		if detail != "name 为必填项; email 必须是邮箱" {
			t.Error(name, detail)
		}
		if detail, header = serve(h, "GET", "/nothing", ""); detail != "不存在" || len(header["Vary"]) != 1 {
			t.Error(name, "routing:", detail, header)
		}
	}
	if detail, _ := serve(server.http.Handler, "GET", "/own", ""); detail != "太频繁" {
		t.Error("own handler:", detail)
	}
}
