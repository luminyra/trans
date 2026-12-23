package rest

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/genproto/googleapis/api/httpbody"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"

	"github.com/luminyra/trans"
)

// A response whose body is known goes out in one write with its length,
// over HTTP/1 and HTTP/2, for HEAD and for errors too.
func TestUnaryContentLength(t *testing.T) {
	newGateway := func() *Gateway {
		g := New(nil, Options{})
		client := healthpb.NewHealthClient(g.Conn())
		raw := func(context.Context, *healthpb.HealthCheckRequest, ...grpc.CallOption) (*httpbody.HttpBody, error) {
			return &httpbody.HttpBody{ContentType: "text/plain", Data: []byte("raw")}, nil
		}
		if err := g.Register(Service{Name: "grpc.health.v1.Health",
			Install:  func(s grpc.ServiceRegistrar) { healthpb.RegisterHealthServer(s, health.NewServer()) },
			Bindings: []Binding{Unary("GET /health", client.Check), Unary("GET /raw", raw)},
		}); err != nil {
			t.Fatal(err)
		}
		return g
	}
	for _, tt := range []struct {
		method, path string
		status       int
		body         string
	}{
		{"GET", "/health", 200, `{"status":"SERVING"}`},
		{"HEAD", "/health", 200, ""},
		{"GET", "/health?service=unknown", 404, "\n"},
		{"GET", "/missing", 404, "\n"},
		{"GET", "/raw", 200, "raw"},
	} {
		check := func(proto int, client *http.Client, url string) *http.Response {
			req, _ := http.NewRequestWithContext(t.Context(), tt.method, url+tt.path, nil)
			res, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(res.Body)
			res.Body.Close()
			if err != nil || res.StatusCode != tt.status || !strings.HasSuffix(string(body), tt.body) || res.ProtoMajor != proto {
				t.Errorf("%s %s: HTTP/%d %d %q %v", tt.method, tt.path, res.ProtoMajor, res.StatusCode, body, err)
			}
			if tt.method == "HEAD" && res.ContentLength != 20 || tt.method != "HEAD" && res.ContentLength != int64(len(body)) {
				t.Errorf("%s %s over HTTP/%d: Content-Length %d for %d bytes", tt.method, tt.path, proto, res.ContentLength, len(body))
			}
			return res
		}
		url, writes := serveCounted(t, newGateway())
		check(1, http.DefaultClient, url)
		if n := writes.Load(); n != 1 {
			t.Errorf("%s %s: %d writes", tt.method, tt.path, n)
		}
		server := httptest.NewUnstartedServer(newGateway())
		server.EnableHTTP2 = true
		server.StartTLS()
		check(2, server.Client(), server.URL)
		server.Close()
	}
}

// ErrorBody may choose a status that has no body, which then has no length.
func TestErrorStatusWithoutBody(t *testing.T) {
	for _, status := range []int{http.StatusNoContent, http.StatusNotModified} {
		for _, http2 := range []bool{false, true} {
			server := httptest.NewUnstartedServer(New(nil, Options{ErrorBody: func(_ *http.Request, p *trans.Problem) any {
				p.Status = status
				return nil
			}}))
			server.EnableHTTP2 = http2
			server.StartTLS()
			req, _ := http.NewRequestWithContext(t.Context(), "GET", server.URL+"/missing", nil)
			res, err := server.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(res.Body)
			res.Body.Close()
			if err != nil || res.StatusCode != status || len(body) != 0 || res.Header.Get("Content-Length") != "" {
				t.Errorf("%s: %d %q %v %v", res.Proto, res.StatusCode, body, res.Header, err)
			}
			server.Close()
		}
	}
}
