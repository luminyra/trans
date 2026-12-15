package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	g "google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestUnary(t *testing.T) {
	got := new(descriptorpb.FileDescriptorProto)
	calls := 0
	call := func(ctx context.Context, in *descriptorpb.FileDescriptorProto, _ ...g.CallOption) (*descriptorpb.FileDescriptorProto, error) {
		calls++
		got = proto.CloneOf(in)
		md, _ := metadata.FromOutgoingContext(ctx)
		if md.Get("authorization")[0] != "Bearer test" {
			t.Fatal(md)
		}
		if in.GetName() == "missing" {
			return nil, status.Error(codes.NotFound, "item missing")
		}
		return in, nil
	}
	gw := gatewayWithBindings(t, Options{},
		Unary("POST /v1/{name}", call, Body("options"), ResponseBody("options.java_package")),
		Unary("PUT /v1/{name}", call, Body("*")),
	)
	request := func(method, path, body string, limit bool) *httptest.ResponseRecorder {
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer test")
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		if limit {
			r.Body = http.MaxBytesReader(w, r.Body, 3)
		}
		gw.ServeHTTP(w, r)
		return w
	}
	w := request("POST", "/v1/actual?package=one&dependency=a&publicDependency=2&options.javaPackage=ignored&name=query&unknown=ignored", `{"javaPackage":"from.body"}`, false)
	if w.Code != 200 || w.Body.String() != `"from.body"` || w.Header().Get("Content-Type") != "application/json" ||
		got.GetName() != "actual" || got.GetPackage() != "one" || strings.Join(got.GetDependency(), ",") != "a" ||
		len(got.GetPublicDependency()) != 1 || got.GetPublicDependency()[0] != 2 {
		t.Fatalf("response = %d %s, request = %v", w.Code, w.Body, got)
	}
	w = request("PUT", "/v1/actual?package=ignored", `{"name":"body","package":"from.body"}`, false)
	if w.Code != 200 || got.GetName() != "actual" || got.GetPackage() != "from.body" || !json.Valid(w.Body.Bytes()) {
		t.Fatalf("response = %d %s, request = %v", w.Code, w.Body, got)
	}
	for _, tt := range []struct {
		name, path, body string
		limit            bool
		code             int
	}{
		{"invalid JSON", "/v1/actual", `{`, false, 400},
		{"multiple JSON bodies", "/v1/actual", `{}{}`, false, 400},
		{"invalid ProtoJSON", "/v1/actual", `{"javaPackage":4}`, false, 400},
		{"invalid query", "/v1/actual?x=%zz", "", false, 400},
		{"invalid repeated value", "/v1/actual?publicDependency=abc", "", false, 400},
		{"oversized body", "/v1/actual", `{"javaPackage":"long"}`, true, 413},
		{"oversized second read", "/v1/actual", `{}     {}`, true, 413},
		{"gRPC error", "/v1/missing", "", false, 404},
	} {
		t.Run(tt.name, func(t *testing.T) {
			w := request("POST", tt.path, tt.body, tt.limit)
			if w.Code != tt.code || !json.Valid(w.Body.Bytes()) {
				t.Fatalf("response = %d %s", w.Code, w.Body)
			}
		})
	}
	if calls != 3 {
		t.Fatalf("backend calls = %d, want 3", calls)
	}
}

func TestUnaryFieldPaths(t *testing.T) {
	msg := new(descriptorpb.FileDescriptorProto)
	r := httptest.NewRequest("GET", "/?options.javaMultipleFiles=true&edition=1000", nil)
	if err := bindRequest(msg, r, map[string]string{"options.java_package": "p"}, testRule(t, msg, "", "", map[string]string{"options.java_package": ""})); err != nil ||
		!msg.GetOptions().GetJavaMultipleFiles() || msg.GetEdition().Number() != 1000 || msg.GetOptions().GetJavaPackage() != "p" {
		t.Fatal(msg, err)
	}
	if _, err := marshalPath(msg, "unknown"); err == nil {
		t.Fatal("accepted unknown response body field")
	}
	data, err := marshalPath(new(descriptorpb.FileDescriptorProto), "options.java_package")
	if err != nil || string(data) != "null" {
		t.Fatalf("absent response field = %s, %v", data, err)
	}
	desc := msg.ProtoReflect().Descriptor()
	if _, err := compileRule(desc, "", "", []string{"unknown"}); err == nil {
		t.Fatal("compiled an unknown path field")
	}
	if _, err := compileRule(desc, "unknown", "", nil); err == nil {
		t.Fatal("compiled an unknown body field")
	}
	// A path value without a compiled capture is a gateway bug.
	if err := bindRequest(msg, r, map[string]string{"unknown": "p"}, testRule(t, msg, "", "", nil)); status.Code(err) != codes.Internal {
		t.Fatal(err)
	}
	mapMsg := new(healthpb.HealthListResponse)
	values := url.Values{"statuses[first]": {`{"status":"SERVING"}`}, "statuses[second]": {`{"status":"NOT_SERVING"}`}}
	if err := bindRequest(mapMsg, httptest.NewRequest("GET", "/?"+values.Encode(), nil), nil, testRule(t, mapMsg, "", "", nil)); err != nil ||
		mapMsg.GetStatuses()["first"].GetStatus() != healthpb.HealthCheckResponse_SERVING ||
		mapMsg.GetStatuses()["second"].GetStatus() != healthpb.HealthCheckResponse_NOT_SERVING {
		t.Fatal(mapMsg, err)
	}
	for _, query := range []string{"name[a]=one", "name[a=one", "package=one&package=two", "options.javaMultipleFiles=bad", "options.javaMultipleFiles=true&options.java_multiple_files=false"} {
		if err := bindRequest(msg, httptest.NewRequest("GET", "/?"+query, nil), nil, testRule(t, msg, "", "", nil)); status.Code(err) != codes.InvalidArgument {
			t.Fatalf("%s: %v", query, err)
		}
	}
}

func TestUnaryInternalErrors(t *testing.T) {
	call := func(context.Context, *descriptorpb.FileDescriptorProto, ...g.CallOption) (*descriptorpb.FileDescriptorProto, error) {
		return &descriptorpb.FileDescriptorProto{Name: new("\xff")}, nil
	}
	err := New(g.NewServer(), Options{}).Register(Service{Name: "s", Install: func(g.ServiceRegistrar) {},
		Bindings: []Binding{Unary("GET /item", call, ResponseBody("missing"))}})
	if err == nil || !strings.Contains(err.Error(), `unknown HTTP response body field "missing"`) {
		t.Fatalf("unknown response field: %v", err)
	}
	gw := gatewayWithBindings(t, Options{}, Unary("GET /item", call))
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, httptest.NewRequest("GET", "/item", nil))
	if w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), "could not encode response") {
		t.Fatal(w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	(*Gateway)(nil).WriteError(w, nil, status.Error(codes.Internal, "\xff"))
	if w.Code != http.StatusInternalServerError {
		t.Fatal(w.Code)
	}
}

func TestUnaryPattern(t *testing.T) {
	call := func(context.Context, *wrapperspb.StringValue, ...g.CallOption) (*wrapperspb.StringValue, error) {
		return wrapperspb.String("ok"), nil
	}
	for _, pattern := range []string{"/v1/items", "GET", " /v1/items", ""} {
		gw := New(g.NewServer(), Options{})
		err := gw.Register(Service{Name: "test.S", Install: func(g.ServiceRegistrar) {}, Bindings: []Binding{Unary(pattern, call)}})
		if err == nil || !strings.Contains(err.Error(), `pattern is not "METHOD /path"`) {
			t.Errorf("Unary(%q): %v", pattern, err)
		}
	}
	// Extra spaces between the method and the path are allowed.
	w := httptest.NewRecorder()
	gatewayWithBindings(t, Options{}, Unary("GET   /v1/items", call)).ServeHTTP(w, httptest.NewRequest("GET", "/v1/items", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /v1/items = %d %s", w.Code, w.Body)
	}
}

type timedRecorder struct {
	*httptest.ResponseRecorder
	read, write   bool
	reads, writes []time.Time
}

func (w *timedRecorder) SetReadDeadline(d time.Time) error {
	w.reads = append(w.reads, d)
	w.read = w.read || !d.IsZero()
	return nil
}
func (w *timedRecorder) SetWriteDeadline(d time.Time) error {
	w.writes = append(w.writes, d)
	w.write = w.write || !d.IsZero()
	return nil
}
func TestDefaultBodyDeadlines(t *testing.T) {
	call := func(_ context.Context, in *wrapperspb.StringValue, _ ...g.CallOption) (*wrapperspb.StringValue, error) {
		return in, nil
	}
	gw := gatewayWithBindings(t, Options{}, Unary("POST /timed", call, Body("*")))
	r := httptest.NewRequest("POST", "/timed", strings.NewReader("\"hi\""))
	r.Header.Set("Content-Type", "application/json")
	w := &timedRecorder{ResponseRecorder: httptest.NewRecorder()}
	gw.ServeHTTP(w, r)
	if !w.read || !w.write || w.Code != 200 {
		t.Errorf("deadlines %+v code %d", w, w.Code)
	}
}

func TestBodyAndResponseDeadlineOwnership(t *testing.T) {
	call := func(_ context.Context, in *wrapperspb.StringValue, _ ...g.CallOption) (*wrapperspb.StringValue, error) {
		return in, nil
	}
	for _, tc := range []struct {
		name               string
		unary, read, write time.Duration
		server             bool
	}{
		{"configured", 0, time.Minute, 2 * time.Minute, false},
		{"call", 3 * time.Minute, 3 * time.Minute, 3 * time.Minute, false},
		{"server", 3 * time.Minute, 0, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gw := gatewayWithBindings(t, Options{UnaryTimeout: tc.unary, BodyReadTimeout: time.Minute, ResponseWriteTimeout: 2 * time.Minute}, Unary("POST /timed", call, Body("*")))
			r := httptest.NewRequest("POST", "/timed", strings.NewReader("\"hi\""))
			r.Header.Set("Content-Type", "application/json")
			if tc.server {
				r = r.WithContext(context.WithValue(r.Context(), http.ServerContextKey, &http.Server{ReadTimeout: time.Second, WriteTimeout: time.Second}))
			}
			w := &timedRecorder{ResponseRecorder: httptest.NewRecorder()}
			start := time.Now()
			gw.ServeHTTP(w, r)
			if w.Code != 200 {
				t.Fatal(w.Code)
			}
			check := func(ds []time.Time, want time.Duration) {
				if tc.server {
					if len(ds) > 0 {
						t.Fatal(ds)
					}
					return
				}
				if len(ds) != 2 || !ds[1].IsZero() || ds[0].Before(start.Add(want)) || ds[0].After(time.Now().Add(want)) {
					t.Fatal(ds, want)
				}
			}
			check(w.reads, tc.read)
			check(w.writes, tc.write)
		})
	}
}
