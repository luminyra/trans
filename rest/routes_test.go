package rest

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/inproc"
	"github.com/luminyra/trans/sse"
	"google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

func testService(name string, bindings ...Binding) Service {
	return Service{
		Name:     name,
		Bindings: bindings,
		Install: func(s grpc.ServiceRegistrar) {
			s.RegisterService(&grpc.ServiceDesc{ServiceName: name, HandlerType: (*any)(nil)}, struct{}{})
		},
	}
}

func testRoute(method, path string) Binding {
	return newBinding(method, path, noAdapter, func(_ *Gateway, w http.ResponseWriter, _ *http.Request, params map[string]string) {
		_, _ = w.Write([]byte(params["name"]))
	})
}

func requestRoute(g *Gateway, method, path string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	g.ServeHTTP(w, httptest.NewRequest(method, path, nil))
	return w
}

func TestRegisterIsAtomic(t *testing.T) {
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	g := New(server, Options{Conn: new(grpc.ClientConn)})
	if err := g.Register(testService("jobs.Current", testRoute("GET", "/jobs/current"))); err != nil {
		t.Fatal(err)
	}
	free := testRoute("GET", "/summary")
	conflict := testRoute("GET", "/{kind}/current")
	if err := g.Register(testService("jobs.All", free, testRoute("GET", "/jobs/{name}"), conflict)); err == nil {
		t.Fatal("accepted overlapping route")
	}
	info := server.GetServiceInfo()
	_, original := info["jobs.Current"]
	_, rejected := info["jobs.All"]
	if len(info) != 1 || rejected || !original {
		t.Fatalf("native services after rejected registration: %v", info)
	}
	for path, want := range map[string]int{"/summary": 404, "/jobs/other": 404, "/jobs/current": 200} {
		if got := requestRoute(g, "GET", path).Code; got != want {
			t.Fatalf("after rejection GET %s = %d, want %d", path, got, want)
		}
	}
	if err := g.Register(testService("jobs.All", free)); err != nil {
		t.Fatal(err)
	}
	if !hasService(server, "jobs.All") || requestRoute(g, "GET", "/summary").Code != 200 {
		t.Fatal("corrected registration did not install both endpoints")
	}
}

func hasService(server *grpc.Server, name string) bool {
	_, ok := server.GetServiceInfo()[name]
	return ok
}

func TestRegisterConflicts(t *testing.T) {
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	g := New(server, Options{Conn: new(grpc.ClientConn)})
	// Both match /jobs/current/logs, and neither is more specific.
	a := testRoute("GET", "/jobs/{id}/logs")
	b := testRoute("GET", "/jobs/current/{part}")
	if err := g.Register(testService("jobs.Both", a, b)); err == nil || !strings.Contains(err.Error(), "/jobs/{id}/logs") {
		t.Fatalf("intra-service conflict = %v", err)
	} else if !strings.HasPrefix(err.Error(), "rest: ") {
		t.Fatalf("error prefix: %v", err)
	}
	if hasService(server, "jobs.Both") || requestRoute(g, "GET", "/jobs/current/x").Code != 404 {
		t.Fatal("intra-service conflict left a partial registration")
	}
	if err := g.Register(testService("jobs.Read", a)); err != nil {
		t.Fatal(err)
	}
	if err := g.Register(testService("jobs.Current", b)); err == nil ||
		!strings.Contains(err.Error(), "jobs.Read") || !strings.Contains(err.Error(), "jobs.Current") {
		t.Fatalf("cross-service conflict = %v", err)
	}
	if err := g.Register(testService("jobs.Update", testRoute("POST", "/jobs/current/{part}"))); err != nil {
		t.Fatal(err)
	}
	// The same shape under another variable name is ambiguous too.
	if err := g.Register(testService("jobs.Again", testRoute("GET", "/jobs/{name}/logs"))); err == nil {
		t.Fatal("accepted a duplicate shape")
	}
}

type namedRoute struct{ method, path string }

// The most specific matching binding handles a request, whatever the order
// of registration.
func TestRouteSpecificity(t *testing.T) {
	routes := []namedRoute{
		{"GET", "/users/{id}"}, {"GET", "/users/me"}, {"DELETE", "/users/{id}"},
		{"GET", "/files/{path=**}"}, {"GET", "/files/{dir}/index"}, {"GET", "/files/readme/index"},
		{"GET", "/v1/{name=**}"}, {"GET", "/v1/items/{id}"},
	}
	for _, order := range [][]namedRoute{routes, reversed(routes)} {
		server := grpc.NewServer()
		g := New(server, Options{Conn: new(grpc.ClientConn)})
		var bindings []Binding
		for _, r := range order {
			bindings = append(bindings, newBinding(r.method, r.path, noAdapter, func(_ *Gateway, w http.ResponseWriter, _ *http.Request, _ map[string]string) {
				_, _ = w.Write([]byte(r.method + " " + r.path))
			}))
		}
		if err := g.Register(testService("users.Users", bindings...)); err != nil {
			t.Fatal(err)
		}
		for _, tc := range []struct{ method, path, want string }{
			{"GET", "/users/me", "GET /users/me"},
			{"GET", "/users/42", "GET /users/{id}"},
			{"DELETE", "/users/me", "DELETE /users/{id}"},
			{"HEAD", "/users/me", "GET /users/me"},
			{"GET", "/files/a/b", "GET /files/{path=**}"},
			{"GET", "/files/a/index", "GET /files/{dir}/index"},
			{"GET", "/files/readme/index", "GET /files/readme/index"},
			{"GET", "/v1/items/7", "GET /v1/items/{id}"},
			{"GET", "/v1/items/7/x", "GET /v1/{name=**}"},
		} {
			w := requestRoute(g, tc.method, tc.path)
			if w.Code != 200 || (tc.method != "HEAD" && w.Body.String() != tc.want) {
				t.Errorf("%s %s = %d %q, want %q", tc.method, tc.path, w.Code, w.Body, tc.want)
			}
		}
		if w := requestRoute(g, "POST", "/users/me"); w.Code != 405 || w.Header().Get("Allow") != "DELETE, GET, HEAD" {
			t.Errorf("POST /users/me = %d %q", w.Code, w.Header().Get("Allow"))
		}
		server.Stop()
	}
}

// A binding without a custom verb never matches a path that ends with a
// registered verb, as google.api.http specifies.
func TestCustomVerbRouting(t *testing.T) {
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	g := New(server, Options{Conn: new(grpc.ClientConn)})
	var bindings []Binding
	for _, r := range []namedRoute{
		{"POST", "/v1/items/{id}:cancel"}, {"DELETE", "/v1/items/{id}"}, {"GET", "/v1/items/{id}"},
		{"GET", "/v1/files/{path=**}"}, {"GET", "/v1/items/{id}:download"},
	} {
		bindings = append(bindings, newBinding(r.method, r.path, noAdapter, func(_ *Gateway, w http.ResponseWriter, _ *http.Request, params map[string]string) {
			_, _ = w.Write([]byte(r.path + " " + params["id"] + params["path"]))
		}))
	}
	if err := g.Register(testService("items.Items", bindings...)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path string
		code         int
		body         string
	}{
		{"POST", "/v1/items/abc:cancel", 200, "/v1/items/{id}:cancel abc"},
		{"DELETE", "/v1/items/abc:cancel", 405, ""},
		{"GET", "/v1/items/abc:download", 200, "/v1/items/{id}:download abc"},
		{"DELETE", "/v1/items/abc", 200, "/v1/items/{id} abc"},
		// An unregistered verb is part of the value.
		{"GET", "/v1/items/a:b", 200, "/v1/items/{id} a:b"},
		// A deep variable without a verb does not take a registered one.
		{"GET", "/v1/files/x/y:cancel", 404, ""},
		{"GET", "/v1/files/x/y:other", 200, "/v1/files/{path=**} x/y:other"},
	} {
		w := requestRoute(g, tc.method, tc.path)
		if w.Code != tc.code || (tc.code == 200 && w.Body.String() != tc.body) {
			t.Errorf("%s %s = %d %q", tc.method, tc.path, w.Code, w.Body)
		}
	}
}

func TestRegisterMissingAdapter(t *testing.T) {
	var open func(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[emptypb.Empty, emptypb.Empty], error)
	for _, tc := range []struct {
		binding Binding
		want    string
	}{
		{SSE("GET /events", healthpb.NewHealthClient(nil).Watch, nil), "SSE"},
		{WebSocket("GET /events", open), "WebSocket"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			server := grpc.NewServer()
			t.Cleanup(server.Stop)
			g := New(server, Options{Conn: new(grpc.ClientConn)})
			if err := g.Register(testService("jobs.Stream", tc.binding)); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("missing adapter error = %v", err)
			}
			if hasService(server, "jobs.Stream") || requestRoute(g, "GET", "/events").Code != 404 {
				t.Fatal("installed service without its adapter")
			}
		})
	}
}

func TestRegisterDuplicateService(t *testing.T) {
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	g := New(server, Options{Conn: new(grpc.ClientConn)})
	testService("jobs.Native").Install(server)
	if err := g.Register(testService("jobs.First")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"jobs.Native", "jobs.First"} {
		if err := g.Register(testService(name, testRoute("GET", "/new"))); err == nil || !strings.Contains(err.Error(), "already registered") {
			t.Fatalf("duplicate %s: %v", name, err)
		}
	}
	if requestRoute(g, "GET", "/new").Code != 404 {
		t.Fatal("installed route for duplicate service")
	}
}

func TestGatewayConfiguration(t *testing.T) {
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	conn := new(grpc.ClientConn)
	g := New(server, Options{Conn: conn})
	if g.Conn() != conn {
		t.Fatal("gateway did not retain the supplied connection")
	}
	for _, tc := range []struct {
		gw      *Gateway
		service Service
	}{
		{nil, testService("jobs.Nil")},
		{g, Service{Name: "jobs.NoInstaller"}},
		{g, testService("")},
		{g, testService("jobs.Zero", Binding{})},
		{g, testService("jobs.BadPath", testRoute("GET", "relative"))},
	} {
		if err := tc.gw.Register(tc.service); err == nil {
			t.Fatalf("accepted invalid configuration for %q", tc.service.Name)
		}
	}
	if err := New(server, Options{}).Register(testService("jobs.NativeOnly")); err != nil {
		t.Fatal(err)
	}
	local := New(server, Options{})
	if _, ok := local.Conn().(*inproc.Conn); !ok {
		t.Fatalf("gateway without a connection uses %T, want an in-process connection", local.Conn())
	}
	if err := local.Register(testService("jobs.InProcess", testRoute("GET", "/in-process"))); err != nil {
		t.Fatal(err)
	}
}

func TestGatewayWithoutServer(t *testing.T) {
	remote := New(nil, Options{Conn: new(grpc.ClientConn)})
	if err := remote.Register(Service{Name: "jobs.Remote", Bindings: []Binding{testRoute("GET", "/remote")}}); err != nil {
		t.Fatal(err)
	}
	if err := remote.Register(Service{Name: "jobs.Remote"}); err == nil {
		t.Fatal("accepted a duplicate remote service")
	}
	if got := requestRoute(remote, "GET", "/remote").Code; got != 200 {
		t.Fatalf("remote route = %d", got)
	}

	local := New(nil, Options{})
	if err := local.Register(Service{Name: "jobs.Local"}); err == nil {
		t.Fatal("in-process gateway accepted a service without an installer")
	}
	if err := local.Register(testService("jobs.Local", testRoute("GET", "/local"))); err != nil {
		t.Fatal(err)
	}
	if requestRoute(local, "GET", "/local").Code != 200 {
		t.Fatal("in-process gateway without a server did not install the route")
	}
}

func TestMount(t *testing.T) {
	opts := Options{UnaryTimeout: time.Second, SSE: new(sse.Server)}
	ep := rpc.NewEndpoint("127.0.0.1:0", rpc.Options{})
	t.Cleanup(func() { _ = ep.Close() })
	g := Mount(ep, opts)
	if g.server != ep.Server() || g.opts.UnaryTimeout != time.Second || g.opts.SSE != opts.SSE {
		t.Fatal("Mount does not share the endpoint's server and options")
	}
	if err := g.Register(testService("jobs.Endpoint")); err != nil || !hasService(ep.Server(), "jobs.Endpoint") {
		t.Fatalf("Register through Mount: %v", err)
	}
}

func TestMountTwice(t *testing.T) {
	ep := rpc.NewEndpoint("127.0.0.1:0", rpc.Options{})
	t.Cleanup(func() { _ = ep.Close() })
	gateway := Mount(ep, Options{})
	if err := gateway.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		endpoint *rpc.Endpoint
		want     string
	}{
		{"already mounted", ep, "rest: endpoint already mounted"},
		{"nil endpoint", nil, "rest: cannot mount a nil endpoint"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if got := recover(); got != tc.want {
					t.Fatalf("Mount panic = %v, want %s", got, tc.want)
				}
			}()
			Mount(tc.endpoint, Options{})
		})
	}
}

func TestConcurrentMounts(t *testing.T) {
	ep := rpc.NewEndpoint("127.0.0.1:0", rpc.Options{})
	t.Cleanup(func() { _ = ep.Close() })
	start := make(chan struct{})
	results := make(chan any, 8)
	for range cap(results) {
		go func() {
			defer func() {
				results <- recover()
			}()
			<-start
			Mount(ep, Options{})
		}()
	}
	close(start)
	var mounted int
	for range cap(results) {
		switch got := <-results; got {
		case nil:
			mounted++
		case "rest: endpoint already mounted":
		default:
			t.Errorf("unexpected Mount panic: %v", got)
		}
	}
	if mounted != 1 {
		t.Fatalf("successful mounts = %d, want 1", mounted)
	}
}

func TestRouteHook(t *testing.T) {
	var routes []string
	g := gatewayWithBindings(t, Options{Route: func(r *http.Request, template string) {
		routes = append(routes, r.Method+" "+template)
	}}, testRoute("GET", "/v1/{name=jobs/*}:run"))
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPost} {
		requestRoute(g, method, "/v1/jobs/a:run")
	}
	requestRoute(g, http.MethodGet, "/missing")
	want := []string{"GET /v1/{name=jobs/*}:run", "HEAD /v1/{name=jobs/*}:run"}
	if !slices.Equal(routes, want) {
		t.Fatalf("routes %q, want %q: only matched requests are reported", routes, want)
	}
}

func TestMux(t *testing.T) {
	m := gatewayWithBindings(t, Options{}, testRoute("GET", "/v1/{name=jobs/*}:run"), testRoute("POST", "/v1/{name=jobs/*}:run"))
	for _, tc := range []struct {
		method, path, want string
		code               int
	}{
		{http.MethodGet, "/v1/jobs/current:run", "jobs/current", 200},
		{http.MethodHead, "/v1/jobs/current:run", "jobs/current", 200},
		{http.MethodDelete, "/v1/jobs/current:run", "", 405},
		{http.MethodGet, "/missing", "", 404},
	} {
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != tc.code || (tc.code == http.StatusOK && w.Body.String() != tc.want) {
			t.Fatalf("%s %s: %d %q", tc.method, tc.path, w.Code, w.Body.String())
		}
		if tc.code == 405 && w.Header().Get("Allow") != "GET, HEAD, POST" {
			t.Fatal(w.Header())
		}
	}

	// An explicit HEAD binding wins over the GET fallback, wherever it is.
	explicit := gatewayWithBindings(t, Options{},
		testRoute("GET", "/v1/{name=items/*}"), testRoute("HEAD", "/v1/items/{name}"))
	if w := requestRoute(explicit, http.MethodHead, "/v1/items/a"); w.Code != 200 || w.Body.String() != "a" {
		t.Fatalf("HEAD = %d %q", w.Code, w.Body)
	}
	// Streaming adapters do not answer HEAD.
	open := func(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[emptypb.Empty, emptypb.Empty], error) {
		return nil, nil
	}
	ws := gatewayWithBindings(t, Options{WebSocket: shutdownWS{}}, WebSocket("GET /chat", open))
	if w := requestRoute(ws, http.MethodHead, "/chat"); w.Code != 405 || w.Header().Get("Allow") != "GET" {
		t.Fatalf("HEAD on WebSocket = %d %v", w.Code, w.Header())
	}
}

func TestMuxEscapedSlash(t *testing.T) {
	m := gatewayWithBindings(t, Options{}, testRoute("GET", "/single/{name}"), testRoute("GET", "/deep/{name=**}"))
	for _, tc := range []struct{ path, want string }{
		{"/single/a%2Fb", "a/b"},
		{"/deep/a%2Fb/c%20d", "a%2Fb/c d"},
	} {
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if w.Code != http.StatusOK || w.Body.String() != tc.want {
			t.Fatalf("%s: response = %d %q, want 200 %q", tc.path, w.Code, w.Body.String(), tc.want)
		}
	}
}

func TestRegisterInstallPanic(t *testing.T) {
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	g := New(server, Options{Conn: new(grpc.ClientConn)})
	s := testService("jobs.Panics", testRoute("GET", "/panics"))
	s.Install = func(grpc.ServiceRegistrar) { panic("install failed") }
	func() {
		defer func() { _ = recover() }()
		_ = g.Register(s)
	}()
	if got := requestRoute(g, "GET", "/panics").Code; got != 404 {
		t.Fatalf("route of a service whose installer panicked = %d, want 404", got)
	}
}

func TestNilGatewayConn(t *testing.T) {
	var g *Gateway
	if g.Conn() != nil {
		t.Fatal("nil gateway returned a connection")
	}
	if err := g.Register(testService("jobs.Nil")); err == nil {
		t.Fatal("nil gateway accepted a service")
	}
}

// A nil *grpc.ClientConn in Options.Conn means in-process, like a nil Conn.
func TestNilClientConnIsLocal(t *testing.T) {
	var conn *grpc.ClientConn
	g := New(grpc.NewServer(), Options{Conn: conn})
	if _, ok := g.Conn().(*inproc.Conn); !ok {
		t.Fatalf("Conn() = %T, want the in-process connection", g.Conn())
	}
}

// Register rejects bindings that could never bind their path variables.
func TestRegisterPathFieldChecks(t *testing.T) {
	var call func(context.Context, *descriptorpb.FileDescriptorProto, ...grpc.CallOption) (*emptypb.Empty, error)
	var open func(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[emptypb.Empty, emptypb.Empty], error)
	for _, tc := range []struct {
		binding Binding
		want    string
	}{
		{Unary("GET /files/{dependency}", call), "must not be repeated"},
		{Unary("GET /files/{options.uninterpreted_option}", call), "must not be repeated"},
		{Unary("GET /files/{options}", call), "well-known value type"},
		{WebSocket("GET /chat/{room}", open), "cannot have variables"},
	} {
		g := New(nil, Options{Conn: new(grpc.ClientConn), WebSocket: shutdownWS{}})
		if err := g.Register(testService("files.Files", tc.binding)); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("Register = %v, want %q", err, tc.want)
		}
	}
}

// A single-segment variable does not match an empty segment.
func TestEmptySegment(t *testing.T) {
	g := New(nil, Options{Conn: new(grpc.ClientConn)})
	if err := g.Register(testService("items.Items", testRoute("GET", "/items/{name}"))); err != nil {
		t.Fatal(err)
	}
	if w := requestRoute(g, "GET", "/items/"); w.Code != http.StatusNotFound {
		t.Fatalf("empty variable: %d %s", w.Code, w.Body)
	}
	if w := requestRoute(g, "GET", "/items/a"); w.Code != 200 || w.Body.String() != "a" {
		t.Fatalf("variable: %d %s", w.Code, w.Body)
	}
}

func reversed[T any](s []T) []T {
	r := slices.Clone(s)
	slices.Reverse(r)
	return r
}

// The gateway logs the errors it answers with by route, at Error for 5xx
// and at Debug otherwise, without the request's body or credentials.
func TestGatewayErrorLog(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	g := localEchoHTTP(t, Options{RPC: rpc.Options{Logger: logger}})
	r := request("GET", "/echo/private", "", "")
	r.Header.Set("Authorization", "Bearer token-123")
	if w := serve(g, r); w.Code != 500 {
		t.Fatal(w.Code)
	}
	if w := serve(g, request("POST", "/echo", "application/json", `{"secret`)); w.Code != 400 {
		t.Fatal(w.Code)
	}
	serve(g, request("GET", "/missing/42", "", ""))
	var records []map[string]any
	for line := range strings.Lines(logs.String()) {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		records = append(records, record)
	}
	if len(records) != 3 {
		t.Fatalf("logs = %s", &logs)
	}
	want := []struct {
		level, route string
		status       float64
	}{{"ERROR", "/echo/{value}", 500}, {"DEBUG", "/echo", 400}, {"DEBUG", "", 404}}
	for i, w := range want {
		r := records[i]
		route, _ := r["route"].(string)
		if r["msg"] != "http gateway error" || r["level"] != w.level || route != w.route || r["status"] != w.status || r["method"] == nil {
			t.Errorf("record %d = %v", i, r)
		}
	}
	if strings.Contains(logs.String(), "token-123") || strings.Contains(logs.String(), "secret") || strings.Contains(logs.String(), "/echo/private") {
		t.Fatalf("logs leak the request: %s", &logs)
	}
	// Info level drops the client errors.
	logs.Reset()
	g = localEchoHTTP(t, Options{RPC: rpc.Options{Logger: slog.New(slog.NewJSONHandler(&logs, nil))}})
	serve(g, request("GET", "/missing", "", ""))
	if logs.Len() != 0 {
		t.Fatalf("logs = %s", &logs)
	}
}
