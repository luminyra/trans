package rest_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rest"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"github.com/luminyra/trans/sse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
)

// Serve the standard gRPC health service to browsers in-process. Generated
// Register<Service>Trans functions build the same Service value.
func ExampleGateway_Register() {
	gw := rest.New(nil, rest.Options{})
	impl := health.NewServer()
	impl.SetServingStatus("orders.v1.OrderService", healthpb.HealthCheckResponse_SERVING)
	client := healthpb.NewHealthClient(gw.Conn())
	err := gw.Register(rest.Service{
		Name:    "grpc.health.v1.Health",
		Install: func(s grpc.ServiceRegistrar) { healthpb.RegisterHealthServer(s, impl) },
		Bindings: []rest.Binding{
			rest.Unary("GET /v1/health/{service}", client.Check),
		},
	})
	if err != nil {
		panic(err)
	}

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, httptest.NewRequest("GET", "/v1/health/orders.v1.OrderService", nil))
	fmt.Println(w.Code, w.Body.String())

	w = httptest.NewRecorder()
	gw.ServeHTTP(w, httptest.NewRequest("GET", "/v1/health/missing", nil))
	fmt.Println(w.Code, w.Header().Get("Content-Type"))
	// Output:
	// 200 {"status":"SERVING"}
	// 404 application/problem+json
}

// Declare reasons as package-level variables so an invalid one panics at
// startup rather than on the first failing request.
var reasonOrderNotFound = trans.Reason("orders.example.com", "ORDER_NOT_FOUND")

// Give an errs error its gRPC status, public message and business reason.
// The gateway turns the reason into the Problem Details type.
func Example_businessReason() {
	err := errs.New("lookup returned no rows",
		trans.Status(trans.NotFound),
		errs.Public.Attr("order not found"),
		reasonOrderNotFound,
	)

	st := status.Convert(rpc.Public(err))
	fmt.Println(st.Code(), st.Message())

	w := httptest.NewRecorder()
	rest.New(nil, rest.Options{}).WriteError(w, httptest.NewRequest("GET", "/", nil), err)
	fmt.Print(w.Code, " ", w.Body.String())
	// Output:
	// NotFound order not found
	// 404 {"type":"https://orders.example.com/problems/order-not-found","title":"Not Found","status":404,"detail":"order not found","code":"NOT_FOUND","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"ORDER_NOT_FOUND","domain":"orders.example.com"}]}
}

// Answer browser errors in an existing product's {code, message} shape.
func ExampleOptions_errorBody() {
	type apiError struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	gw := rest.New(nil, rest.Options{
		ErrorBody: func(_ *http.Request, e *trans.Problem) any {
			return apiError{Code: e.Code.String(), Message: e.Message}
		},
	})

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, httptest.NewRequest("GET", "/v1/missing", nil))
	fmt.Print(w.Code, " ", w.Header().Get("Content-Type"), " ", w.Body.String())
	// Output:
	// 404 application/json {"code":"NOT_FOUND","message":"Not Found"}
}

// Run an endpoint and publish readiness on its aggregate health service.
// Mount the gateway and register browser bindings before Start.
func ExampleMount() {
	endpoint := rpc.NewEndpoint("127.0.0.1:0", rpc.Options{})
	defer endpoint.Close()
	gw := rest.Mount(endpoint, rest.Options{UnaryTimeout: 5 * time.Second}) // gw.Register(...) for each service.

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := endpoint.Start(ctx); err != nil {
		panic(err)
	}
	conn, err := grpc.NewClient(endpoint.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	client := healthpb.NewHealthClient(conn)

	// The endpoint starts NOT_SERVING until the application is ready.
	before, err := client.Check(ctx, new(healthpb.HealthCheckRequest))
	if err != nil {
		panic(err)
	}
	endpoint.SetReady(true)
	after, err := client.Check(ctx, new(healthpb.HealthCheckRequest))
	if err != nil {
		panic(err)
	}
	fmt.Println(before.GetStatus(), after.GetStatus())

	fmt.Println(gw.Shutdown(ctx), endpoint.Shutdown(ctx))
	// Output:
	// NOT_SERVING SERVING
	// <nil> <nil>
}

// Stream a server-streaming RPC to fetch or curl -N as newline-delimited
// JSON. health.Watch sends the current status and then each change.
func ExampleServerStream() {
	gw := rest.New(nil, rest.Options{})
	impl := health.NewServer()
	impl.SetServingStatus("orders.v1.OrderService", healthpb.HealthCheckResponse_SERVING)
	client := healthpb.NewHealthClient(gw.Conn())
	err := gw.Register(rest.Service{
		Name:     "grpc.health.v1.Health",
		Install:  func(s grpc.ServiceRegistrar) { healthpb.RegisterHealthServer(s, impl) },
		Bindings: []rest.Binding{rest.ServerStream("GET /v1/health/{service}:watch", client.Watch)},
	})
	if err != nil {
		panic(err)
	}
	web := httptest.NewServer(gw)
	defer web.Close()

	res, err := http.Get(web.URL + "/v1/health/orders.v1.OrderService:watch")
	if err != nil {
		panic(err)
	}
	defer res.Body.Close()
	lines := bufio.NewScanner(res.Body)
	lines.Scan()
	fmt.Println(res.Header.Get("Content-Type"), lines.Text())
	impl.SetServingStatus("orders.v1.OrderService", healthpb.HealthCheckResponse_NOT_SERVING)
	lines.Scan()
	fmt.Println(lines.Text())
	// Output:
	// application/x-ndjson {"result":{"status":"SERVING"}}
	// {"result":{"status":"NOT_SERVING"}}
}

// Front a gRPC server in another process. With Options.Conn the gateway has
// no gRPC server of its own and services are registered without Install.
func ExampleOptions_conn() {
	// The remote process; here a loopback server for the example.
	remote := grpc.NewServer()
	impl := health.NewServer()
	impl.SetServingStatus("orders.v1.OrderService", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(remote, impl)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	go remote.Serve(listener)
	defer remote.Stop()

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	gw := rest.New(nil, rest.Options{Conn: conn, UnaryTimeout: 5 * time.Second})
	client := healthpb.NewHealthClient(gw.Conn())
	err = gw.Register(rest.Service{
		Name:     "grpc.health.v1.Health",
		Bindings: []rest.Binding{rest.Unary("GET /v1/health/{service}", client.Check)},
	})
	if err != nil {
		panic(err)
	}

	w := httptest.NewRecorder()
	gw.ServeHTTP(w, httptest.NewRequest("GET", "/v1/health/orders.v1.OrderService", nil))
	fmt.Println(w.Code, w.Body.String())
	// Output:
	// 200 {"status":"SERVING"}
}

// Write trace context from the HTTP request into the RPC's metadata. With
// obs/telemetry the function body is ins.Propagator().Inject(ctx, md); this
// example writes a fixed key so it needs no tracing SDK.
func ExampleOptions_propagate() {
	logMetadata := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		fmt.Println("traceparent:", md.Get("traceparent"))
		return handler(ctx, req)
	}
	gw := rest.New(nil, rest.Options{
		RPC: rpc.Options{UnaryInterceptors: []grpc.UnaryServerInterceptor{logMetadata}},
		Propagate: func(_ context.Context, md rpc.MetadataCarrier) {
			md.Set("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
		},
	})
	impl := health.NewServer()
	impl.SetServingStatus("orders.v1.OrderService", healthpb.HealthCheckResponse_SERVING)
	client := healthpb.NewHealthClient(gw.Conn())
	err := gw.Register(rest.Service{
		Name:     "grpc.health.v1.Health",
		Install:  func(s grpc.ServiceRegistrar) { healthpb.RegisterHealthServer(s, impl) },
		Bindings: []rest.Binding{rest.Unary("GET /v1/health/{service}", client.Check)},
	})
	if err != nil {
		panic(err)
	}

	gw.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("GET", "/v1/health/orders.v1.OrderService", nil))
	// Output:
	// traceparent: [00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01]
}

// Subscribe a browser EventSource to a server-streaming RPC. Resume writes
// the browser's Last-Event-ID into a request field so the service can pick up
// where the browser left off; here it selects the watched service.
func ExampleSSE() {
	events := &sse.Server{HeartbeatInterval: -1}
	gw := rest.New(nil, rest.Options{SSE: events})
	impl := health.NewServer()
	impl.SetServingStatus("orders.v1.OrderService", healthpb.HealthCheckResponse_SERVING)
	client := healthpb.NewHealthClient(gw.Conn())
	err := gw.Register(rest.Service{
		Name:    "grpc.health.v1.Health",
		Install: func(s grpc.ServiceRegistrar) { healthpb.RegisterHealthServer(s, impl) },
		Bindings: []rest.Binding{rest.SSE("GET /v1/health:events", client.Watch,
			func(r *healthpb.HealthCheckResponse) string { return r.GetStatus().String() },
			rest.Resume("service"),
		)},
	})
	if err != nil {
		panic(err)
	}
	web := httptest.NewServer(gw)
	defer web.Close()
	defer gw.Shutdown(context.Background())

	req, err := http.NewRequest("GET", web.URL+"/v1/health:events", nil)
	if err != nil {
		panic(err)
	}
	req.Header.Set("Last-Event-ID", "orders.v1.OrderService")
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		panic(err)
	}
	defer res.Body.Close()
	fmt.Println(res.Header.Get("Content-Type"))
	lines := bufio.NewScanner(res.Body)
	for lines.Scan() && lines.Text() != "" {
		fmt.Println(lines.Text())
	}
	// Output:
	// text/event-stream
	// id: SERVING
	// data: {"status":"SERVING"}
}

// Use the same server middleware for native calls and the in-process gateway.
func ExampleOptions_middleware() {
	unary, stream := mw.ServerChain(mw.Recover(nil), mw.Propagate(), mw.Deadline(mw.DeadlineConfig{}))
	endpoint := rpc.NewEndpoint(":9090", rpc.Options{UnaryInterceptors: unary, StreamInterceptors: stream})
	defer endpoint.Close()
	gw := rest.Mount(endpoint, rest.Options{ForwardHeaders: []string{"X-Request-ID"}})
	defer gw.Shutdown(context.Background())
	fmt.Println(len(unary), len(stream))
	// Output: 3 3
}

// A gateway builds the services of a backend from its server reflection,
// and builds them again on reload. Here the backend is the gRPC health
// service, which declares no HTTP routes, called over gRPC-Web.
func ExampleDynamicServices() {
	backend := grpc.NewServer()
	healthpb.RegisterHealthServer(backend, health.NewServer())
	reflection.Register(backend)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	go backend.Serve(lis)
	defer backend.Stop()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		panic(err)
	}
	defer conn.Close()

	gw := rest.New(nil, rest.Options{GRPCWeb: true})
	reload := func(ctx context.Context) error {
		files, err := rest.ReflectFiles(ctx, conn, "grpc.health.v1.Health")
		if err != nil {
			return err
		}
		services, err := rest.DynamicServices(files, conn, "grpc.health.v1.Health")
		if err != nil {
			return err
		}
		return gw.ReplaceAll(services...)
	}
	if err := reload(context.Background()); err != nil {
		panic(err)
	}

	// A gRPC-Web request with one empty message: a five-byte frame header.
	r := httptest.NewRequest("POST", "/grpc.health.v1.Health/Check", bytes.NewReader(make([]byte, 5)))
	r.Header.Set("Content-Type", "application/grpc-web+proto")
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, r)
	body := w.Body.Bytes()
	response := body[:5+body[4]] // SERVING
	fmt.Printf("response %x\n", response[5:])
	fmt.Printf("trailer %q\n", body[len(response)+5:])
	// Output:
	// response 0801
	// trailer "grpc-status: 0\r\n"
}

// Serve HTTPS with HTTP/2 from a certificate that GetCertificate returns,
// and limit the size of request headers.
func ExampleNewServer() {
	// httptest generates a certificate for 127.0.0.1 with its own TLS server,
	// which this example borrows. A real server loads one with
	// tls.LoadX509KeyPair.
	sample := httptest.NewTLSServer(http.NotFoundHandler())
	cert := sample.TLS.Certificates[0]
	trusted := x509.NewCertPool()
	trusted.AddCert(sample.Certificate())
	sample.Close()

	server := rest.NewServer(rest.ServerOptions{
		GRPCAddr: "127.0.0.1:0",
		HTTPAddr: "127.0.0.1:0",
		// GetCertificate runs for each handshake, so a renewed certificate
		// needs no restart. TLSConfig makes the server negotiate HTTP/2.
		TLSConfig: &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			return &cert, nil
		}},
		// At most 100 streams run at once on each HTTP/2 connection.
		HTTP2: &http.HTTP2Config{MaxConcurrentStreams: 100},
		// Request headers over 8 KiB are refused, on HTTP/1 and HTTP/2.
		MaxHeaderBytes: 8 << 10,
		Handlers: map[string]http.Handler{"GET /ping": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = fmt.Fprint(w, r.Proto)
		})},
	})
	if err := server.Start(context.Background()); err != nil {
		panic(err)
	}
	defer server.Close()

	client := &http.Client{Transport: &http.Transport{
		TLSClientConfig:   &tls.Config{RootCAs: trusted},
		ForceAttemptHTTP2: true,
	}}
	defer client.CloseIdleConnections()
	res, err := client.Get("https://" + server.HTTPAddr().String() + "/ping")
	if err != nil {
		panic(err)
	}
	body, _ := io.ReadAll(res.Body)
	res.Body.Close()
	fmt.Println(res.Proto, string(body))

	// The client refuses a header list that the server has not allowed.
	req, err := http.NewRequest("GET", "https://"+server.HTTPAddr().String()+"/ping", nil)
	if err != nil {
		panic(err)
	}
	req.Header.Set("X-Padding", string(make([]byte, 16<<10)))
	_, err = client.Do(req)
	fmt.Println(err != nil)
	// Output:
	// HTTP/2.0 HTTP/2.0
	// true
}

// Serve HTTP/1 and HTTP/2 with prior knowledge, without TLS, from one
// listener, for a gRPC-Web or HTTP/2 proxy in front of the server.
func ExampleServerOptions_protocols() {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	server := rest.NewServer(rest.ServerOptions{
		GRPCAddr:  "127.0.0.1:0",
		HTTPAddr:  "127.0.0.1:0",
		Protocols: &protocols,
		Handlers: map[string]http.Handler{"GET /ping": http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = fmt.Fprint(w, r.Proto)
		})},
	})
	if err := server.Start(context.Background()); err != nil {
		panic(err)
	}
	defer server.Close()
	url := "http://" + server.HTTPAddr().String() + "/ping"

	// One client speaks HTTP/1 only, the other sends HTTP/2 with prior knowledge.
	var http1, h2c http.Protocols
	http1.SetHTTP1(true)
	h2c.SetUnencryptedHTTP2(true)
	for _, p := range []*http.Protocols{&http1, &h2c} {
		client := &http.Client{Transport: &http.Transport{Protocols: p}}
		res, err := client.Get(url)
		if err != nil {
			panic(err)
		}
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		fmt.Println(res.Proto, string(body))
		client.CloseIdleConnections()
	}
	// Output:
	// HTTP/1.1 HTTP/1.1
	// HTTP/2.0 HTTP/2.0
}
