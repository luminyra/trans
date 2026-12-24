package rest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/sse"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestErrorsAreProblemJSON(t *testing.T) {
	notFound, err := status.New(codes.NotFound, "job is missing").WithDetails(wrapperspb.String("job-42"))
	if err != nil {
		t.Fatal(err)
	}
	badDetails := status.New(codes.InvalidArgument, "unserializable").Proto()
	badDetails.Details = []*anypb.Any{{TypeUrl: "example.test/unknown"}}
	call := func(_ context.Context, req *wrapperspb.StringValue, opts ...grpc.CallOption) (*emptypb.Empty, error) {
		switch req.Value {
		case "quota":
			return nil, publicStatus(opts, status.Error(codes.ResourceExhausted, "quota exhausted"))
		case "bad-details":
			return nil, publicStatus(opts, status.FromProto(badDetails).Err())
		case "dial":
			// Created by the client, so the backend never filtered it.
			return nil, status.Error(codes.Unavailable, "dial tcp 10.0.0.7:9090: connect: connection refused")
		default:
			return nil, publicStatus(opts, fmt.Errorf("private diagnostic: %w", notFound.Err()))
		}
	}
	events := &sse.Server{InitialResponseDelay: -1}
	open := func(context.Context, *emptypb.Empty, ...grpc.CallOption) (grpc.ServerStreamingClient[emptypb.Empty], error) {
		return nil, errors.New("private subscription diagnostic")
	}
	newGateway := func(s *sse.Server) *Gateway {
		return gatewayWithBindings(t, Options{SSE: s},
			Unary("POST /job", call, Body("*")),
			Unary("PUT /job", call, Body("*")),
			SSE("GET /events", open, nil),
		)
	}
	g := newGateway(events)
	drained := new(sse.Server)
	drained.Drain()
	for _, tc := range []struct {
		name, method, path, body string
		gateway                  *Gateway
		status                   int
		rpcCode, detail, allow   string
		details                  []any
		limit                    bool
	}{
		{name: "unary status", gateway: g, method: "POST", path: "/job", body: `"missing"`, status: 404, rpcCode: "NOT_FOUND", detail: "job is missing",
			details: []any{map[string]any{"@type": "type.googleapis.com/google.protobuf.StringValue", "value": "job-42"}}},
		{name: "unary binding", gateway: g, method: "POST", path: "/job", body: "{", status: 400, rpcCode: "INVALID_ARGUMENT", detail: "invalid JSON request body"},
		{name: "sse before first event", gateway: g, method: "GET", path: "/events", status: 500, rpcCode: "INTERNAL", detail: "Internal Server Error"},
		{name: "sse draining", gateway: newGateway(drained), method: "GET", path: "/events", status: 503, rpcCode: "UNAVAILABLE", detail: "Service Unavailable"},
		{name: "missing route", gateway: g, method: "GET", path: "/missing", status: 404, rpcCode: "NOT_FOUND", detail: "Not Found"},
		{name: "unsupported method", gateway: g, method: "GET", path: "/job", status: 405, rpcCode: "UNIMPLEMENTED", detail: "Method Not Allowed", allow: "POST, PUT"},
		{name: "oversized body", gateway: g, method: "POST", path: "/job", body: `"oversized"`, status: 413, rpcCode: "RESOURCE_EXHAUSTED", detail: "Request Entity Too Large", limit: true},
		{name: "quota exhausted", gateway: g, method: "POST", path: "/job", body: `"quota"`, status: 429, rpcCode: "RESOURCE_EXHAUSTED", detail: "quota exhausted"},
		{name: "client-side status", gateway: g, method: "POST", path: "/job", body: `"dial"`, status: 503, rpcCode: "UNAVAILABLE", detail: "Service Unavailable"},
		{name: "unencodable details", gateway: g, method: "POST", path: "/job", body: `"bad-details"`, status: 400, rpcCode: "INVALID_ARGUMENT", detail: "unserializable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			if tc.limit {
				r.Body = http.MaxBytesReader(w, r.Body, 3)
			}
			tc.gateway.ServeHTTP(w, r)
			checkHTTPGolden(t, w)
			if w.Code != tc.status || w.Header().Get("Content-Type") != "application/problem+json" || w.Header().Get("X-Content-Type-Options") != "nosniff" || w.Header().Get("Allow") != tc.allow {
				t.Fatalf("response = %d, headers %v, body %s", w.Code, w.Header(), w.Body)
			}
			want := map[string]any{"title": http.StatusText(tc.status), "status": float64(tc.status), "code": tc.rpcCode, "detail": tc.detail}
			if tc.details != nil {
				want["details"] = tc.details
			}
			var got map[string]any
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("problem = %v, error %v, want %v", got, err, want)
			}
		})
	}
}

// A refusal with a detail of a type that the gateway does not know keeps its
// status, message and reason, and the log says what was left out.
func TestUnknownDetailIsLeftOut(t *testing.T) {
	st, err := status.New(codes.FailedPrecondition, "The order is closed.").WithDetails(
		&errdetails.ErrorInfo{Domain: "orders.example.com", Reason: "ORDER_CLOSED"})
	if err != nil {
		t.Fatal(err)
	}
	refusal := st.Proto()
	refusal.Details = slices.Insert(refusal.Details, 0, &anypb.Any{TypeUrl: "type.googleapis.com/orders.v1.Closed", Value: []byte("private")})
	var log bytes.Buffer
	g := New(nil, Options{RPC: rpc.Options{Logger: slog.New(slog.NewTextHandler(&log, nil))}})
	w := httptest.NewRecorder()
	g.WriteError(w, httptest.NewRequest("POST", "/orders/42", nil), status.FromProto(refusal).Err())
	const want = `{"type":"https://orders.example.com/problems/order-closed","title":"Bad Request","status":400,"detail":"The order is closed.",` +
		`"code":"FAILED_PRECONDITION","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"ORDER_CLOSED","domain":"orders.example.com"}]}`
	var got, expected any
	if err := errors.Join(json.Unmarshal(w.Body.Bytes(), &got), json.Unmarshal([]byte(want), &expected)); err != nil || w.Code != 400 || !reflect.DeepEqual(got, expected) {
		t.Errorf("response = %d %s, %v", w.Code, w.Body, err)
	}
	if out := log.String(); strings.Count(out, "\n") != 1 || !strings.Contains(out, "level=WARN") || !strings.Contains(out, "orders.v1.Closed") || strings.Contains(out, "private") {
		t.Errorf("log = %s", out)
	}
}

func TestBodyLimitStatus(t *testing.T) {
	err := rpc.Public(fmt.Errorf("reading request: %w", &http.MaxBytesError{Limit: 3}))
	if code := status.Code(err); code != codes.ResourceExhausted {
		t.Fatalf("body limit gRPC code = %v", code)
	}
	w := httptest.NewRecorder()
	(*Gateway)(nil).WriteError(w, nil, fmt.Errorf("handling request: %w", err))
	if w.Code != http.StatusRequestEntityTooLarge || strings.Contains(w.Body.String(), "handling request") {
		t.Fatalf("body limit response = %d %s", w.Code, w.Body)
	}
}

// handshakeError is a rejection that names its HTTP status, as sse and ws report them.
type handshakeError int

func (e handshakeError) Error() string   { return "private handshake diagnostic" }
func (e handshakeError) HTTPStatus() int { return int(e) }

// rejectingWS rejects every handshake with its status.
type rejectingWS int

func (s rejectingWS) Serve(w http.ResponseWriter, r *http.Request, _ func(context.Context) (WebSocketStream, error), onError func(http.ResponseWriter, *http.Request, error)) {
	onError(w, r, handshakeError(s))
}

func TestCustomErrorFormat(t *testing.T) {
	type body struct {
		Code    string `json:"code"`
		Message string `json:"message"`
		Path    string `json:"path"`
	}
	var got []*trans.Problem
	opts := Options{
		SSE:       &sse.Server{InitialResponseDelay: -1},
		WebSocket: rejectingWS(http.StatusForbidden),
		ErrorBody: func(r *http.Request, e *trans.Problem) any {
			got = append(got, e)
			return body{e.Code.String(), e.Message, r.URL.Path}
		},
	}
	call := func(_ context.Context, req *wrapperspb.StringValue, opts ...grpc.CallOption) (*emptypb.Empty, error) {
		return nil, publicStatus(opts, status.Error(codes.NotFound, "job is missing"))
	}
	open := func(context.Context, *emptypb.Empty, ...grpc.CallOption) (grpc.ServerStreamingClient[emptypb.Empty], error) {
		return nil, errors.New("private subscription diagnostic")
	}
	chat := func(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[emptypb.Empty, emptypb.Empty], error) {
		return nil, errors.New("not reached")
	}
	g := gatewayWithBindings(t, opts,
		Unary("POST /job", call, Body("*")),
		SSE("GET /events", open, nil),
		WebSocket("GET /chat", chat),
	)
	for _, tc := range []struct {
		name, method, path, contentType string
		status                          int
		code, message                   string
	}{
		{"rpc error", "POST", "/job", "application/json", 404, "NOT_FOUND", "job is missing"},
		{"media type", "POST", "/job", "text/plain", 415, "INVALID_ARGUMENT", "Unsupported Media Type"},
		{"missing route", "GET", "/missing", "", 404, "NOT_FOUND", "Not Found"},
		{"method", "GET", "/job", "", 405, "UNIMPLEMENTED", "Method Not Allowed"},
		{"sse before first event", "GET", "/events", "", 500, "INTERNAL", "Internal Server Error"},
		{"websocket handshake", "GET", "/chat", "", 403, "PERMISSION_DENIED", "Forbidden"},
	} {
		got = nil
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(`"x"`))
		if tc.contentType != "" {
			r.Header.Set("Content-Type", tc.contentType)
		}
		w := serve(g, r)
		var b body
		err := json.Unmarshal(w.Body.Bytes(), &b)
		if err != nil || len(got) != 1 || got[0].Status != tc.status || got[0].Message != tc.message ||
			w.Code != tc.status || w.Header().Get("Content-Type") != "application/json" || w.Header().Get("X-Content-Type-Options") != "nosniff" ||
			b != (body{tc.code, tc.message, tc.path}) {
			t.Errorf("%s: response %d %v %s, err %v", tc.name, w.Code, w.Header(), w.Body, err)
		}
	}

	// Handlers around the gateway answer in the same format, and details stay reachable.
	got = nil
	st, _ := status.New(codes.Unauthenticated, "sign in").WithDetails(wrapperspb.String("hint"))
	w := httptest.NewRecorder()
	g.WriteError(w, httptest.NewRequest("GET", "/login", nil), fmt.Errorf("auth: %w", st.Err()))
	if len(got) != 1 || w.Code != 401 || w.Body.String() != `{"code":"UNAUTHENTICATED","message":"sign in","path":"/login"}`+"\n" ||
		len(got[0].Details) != 1 {
		t.Fatalf("WriteError response %d %s", w.Code, w.Body)
	}
	got = nil
	g.WriteError(httptest.NewRecorder(), nil, nil)
	if got != nil {
		t.Fatal("WriteError wrote a nil error")
	}
}

func TestCustomErrorStatusAndFallback(t *testing.T) {
	for _, tc := range []struct {
		name   string
		fn     func(*http.Request, *trans.Problem) any
		status int
		body   string
	}{
		{"status 200", func(_ *http.Request, e *trans.Problem) any {
			e.Status = 200
			return map[string]string{"code": e.Code.String()}
		}, 200, `{"code":"NOT_FOUND"}`},
		{"invalid status ignored", func(_ *http.Request, e *trans.Problem) any { e.Status = 99; return e.Code.String() }, 404, `"NOT_FOUND"`},
		{"nil keeps problem details", func(_ *http.Request, e *trans.Problem) any { e.Status = 410; return nil }, 410, `"code":"NOT_FOUND"`},
		{"unencodable body", func(*http.Request, *trans.Problem) any { return func() {} }, 500, `"code":"INTERNAL"`},
	} {
		g := New(grpc.NewServer(), Options{ErrorBody: tc.fn})
		w := httptest.NewRecorder()
		g.WriteError(w, nil, status.Error(codes.NotFound, "gone"))
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.body) {
			t.Errorf("%s: response %d %s", tc.name, w.Code, w.Body)
		}
	}
	if e := (&trans.Problem{Code: trans.Code(99)}); e.Code.String() != "UNKNOWN" {
		t.Error("unknown code name")
	}
}

func TestHTTPStatusErrors(t *testing.T) {
	for _, tc := range []struct {
		status   int
		httpCode int
		rpcCode  codes.Code
	}{
		{400, 400, codes.InvalidArgument},
		{401, 401, codes.Unauthenticated},
		{403, 403, codes.PermissionDenied},
		{404, 404, codes.NotFound},
		{405, 405, codes.Unimplemented},
		{409, 409, codes.Aborted},
		{413, 413, codes.ResourceExhausted},
		{415, 415, codes.InvalidArgument},
		{418, 418, codes.InvalidArgument},
		{426, 426, codes.InvalidArgument},
		{429, 429, codes.ResourceExhausted},
		{501, 501, codes.Unimplemented},
		{502, 502, codes.Internal},
		{503, 503, codes.Unavailable},
		{504, 504, codes.DeadlineExceeded},
		{200, 500, codes.Internal}, // not an error status: treated as an unknown error
		{600, 500, codes.Internal},
	} {
		err := rpc.Public(fmt.Errorf("wrapped: %w", handshakeError(tc.status)))
		w := httptest.NewRecorder()
		(*Gateway)(nil).WriteError(w, nil, err)
		if status.Code(err) != tc.rpcCode || w.Code != tc.httpCode || strings.Contains(w.Body.String(), "private") {
			t.Errorf("HTTPStatus %d: code %v, response %d %s", tc.status, status.Code(err), w.Code, w.Body)
		}
	}
}

// The sse and ws modules write their own rejections without importing the
// gateway. They must keep the gateway's problem format.
func TestStreamingProblemsMatchGateway(t *testing.T) {
	gateway := httptest.NewRecorder()
	(*Gateway)(nil).WriteError(gateway, nil, newHTTPStatusError(http.StatusServiceUnavailable))

	events := new(sse.Server)
	if err := events.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	stream := httptest.NewRecorder()
	events.Serve(stream, httptest.NewRequest("GET", "/events", nil), func(context.Context, sse.Emitter) error { return nil }, nil)

	if gateway.Code != stream.Code || gateway.Body.String() != stream.Body.String() {
		t.Fatalf("gateway %d %s, sse %d %s", gateway.Code, gateway.Body, stream.Code, stream.Body)
	}
	for _, key := range []string{"Content-Type", "X-Content-Type-Options"} {
		if gateway.Header().Get(key) != stream.Header().Get(key) {
			t.Errorf("%s: gateway %q, sse %q", key, gateway.Header().Get(key), stream.Header().Get(key))
		}
	}
}
