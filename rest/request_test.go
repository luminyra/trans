package rest

import (
	"cmp"
	"context"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/luminyra/trans/sse"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Exercise each binding through its registered handler. A nil expected request
// also checks that a rejected request never reached the upstream RPC.
func checkRequestRoutes[In any, Request Message[In]](
	t *testing.T, template, target string, query url.Values, want Request, status int,
) {
	t.Helper()
	for _, transport := range []string{"unary", "sse"} {
		t.Run(transport, func(t *testing.T) {
			var got Request
			var binding Binding
			if transport == "unary" {
				binding = Unary("GET "+template,
					func(_ context.Context, req Request, _ ...grpc.CallOption) (*wrapperspb.StringValue, error) {
						got = req
						return wrapperspb.String("ok"), nil
					})
			} else {
				binding = SSE("GET "+template,
					func(_ context.Context, req Request, _ ...grpc.CallOption) (grpc.ServerStreamingClient[wrapperspb.StringValue], error) {
						got = req
						return receiveStream{recv: func() (*wrapperspb.StringValue, error) { return nil, io.EOF }}, nil
					}, nil)
			}
			gw := gatewayWithBindings(t, Options{SSE: &sse.Server{InitialResponseDelay: -1, HeartbeatInterval: -1}}, binding)
			w := httptest.NewRecorder()
			gw.ServeHTTP(w, httptest.NewRequest(http.MethodGet, target+"?"+query.Encode(), nil))
			if w.Code != status || !proto.Equal(got, want) {
				t.Fatalf("HTTP %d, body %s, upstream %v; want HTTP %d, upstream %v", w.Code, w.Body, got, status, want)
			}
		})
	}
}

func TestUnknownQueryIgnored(t *testing.T) {
	query := url.Values{"unknown": {"one", "two"}, "package": {"example"}}
	checkRequestRoutes(t, "/files", "/files", query, &descriptorpb.FileDescriptorProto{Package: new("example")}, 200)
}

func TestFieldNamesProtoAndJSON(t *testing.T) {
	for _, tc := range []struct{ pathField, queryAlias, repeated string }{
		{"options.java_package", "options.javaPackage", "public_dependency"},
		{"options.javaPackage", "options.java_package", "publicDependency"},
	} {
		t.Run(tc.pathField, func(t *testing.T) {
			query := url.Values{
				tc.queryAlias:               {"from-query"},
				tc.repeated:                 {"7"},
				"options.javaMultipleFiles": {"true"},
			}
			want := &descriptorpb.FileDescriptorProto{
				Options:          &descriptorpb.FileOptions{JavaPackage: new("from-path"), JavaMultipleFiles: new(true)},
				PublicDependency: []int32{7},
			}
			checkRequestRoutes(t, "/files/{"+tc.pathField+"}", "/files/from-path", query, want, 200)
		})
	}
	t.Run("distinct map keys", func(t *testing.T) {
		query := url.Values{
			"statuses[first]":  {`{"status":"SERVING"}`},
			"statuses[second]": {`{"status":"NOT_SERVING"}`},
		}
		want := &healthpb.HealthListResponse{Statuses: map[string]*healthpb.HealthCheckResponse{
			"first":  {Status: healthpb.HealthCheckResponse_SERVING},
			"second": {Status: healthpb.HealthCheckResponse_NOT_SERVING},
		}}
		checkRequestRoutes(t, "/health", "/health", query, want, 200)
	})
}

func TestDuplicateQueryRejected(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query url.Values
	}{
		{"scalar", url.Values{"name": {"one", "two"}}},
		{"repeated field aliases", url.Values{"public_dependency": {"1"}, "publicDependency": {"2"}}},
		{"message and its field", url.Values{"options": {`{"javaPackage":"a"}`}, "options.java_package": {"b"}}},
		{"proto and JSON aliases", url.Values{"options.java_package": {"one"}, "options.javaPackage": {"two"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkRequestRoutes(t, "/files", "/files", tc.query, (*descriptorpb.FileDescriptorProto)(nil), 400)
		})
	}
	t.Run("repeated map key", func(t *testing.T) {
		query := url.Values{"statuses[first]": {`{"status":"SERVING"}`, `{"status":"SERVING"}`}}
		checkRequestRoutes(t, "/health", "/health", query, (*healthpb.HealthListResponse)(nil), 400)
	})
}

func TestRepeatedQueryValues(t *testing.T) {
	query := url.Values{"dependency": {"one", "two"}, "publicDependency": {"1", "2"}}
	want := &descriptorpb.FileDescriptorProto{Dependency: []string{"one", "two"}, PublicDependency: []int32{1, 2}}
	checkRequestRoutes(t, "/files", "/files", query, want, 200)
}

func TestOneofQueryConflict(t *testing.T) {
	// Map iteration once made the last member win at random. Both orders must fail.
	for range 20 {
		checkRequestRoutes(t, "/values", "/values",
			url.Values{"number_value": {"1"}, "string_value": {"x"}}, (*structpb.Value)(nil), 400)
	}
	t.Run("path and query", func(t *testing.T) {
		checkRequestRoutes(t, "/values/{string_value}", "/values/x",
			url.Values{"bool_value": {"true"}}, (*structpb.Value)(nil), 400)
	})
	t.Run("same member", func(t *testing.T) {
		checkRequestRoutes(t, "/values/{string_value}", "/values/x",
			url.Values{"stringValue": {"ignored"}}, structpb.NewStringValue("x"), 200)
	})
}

func TestQueryOverlapsBody(t *testing.T) {
	msg := new(descriptorpb.FileDescriptorProto)
	r := httptest.NewRequest(http.MethodPost, "/?options="+url.QueryEscape(`{"javaMultipleFiles":true}`), strings.NewReader(`"from.body"`))
	if err := bindRequest(msg, r, nil, testRule(t, msg, "options.java_package", "", nil)); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("query replacing the body field's parent: %v, request %v", err, msg)
	}
	msg = new(descriptorpb.FileDescriptorProto)
	r = httptest.NewRequest(http.MethodPost, "/?options.javaPackage=ignored&options.javaMultipleFiles=true", strings.NewReader(`{"javaPackage":"from.body"}`))
	if err := bindRequest(msg, r, nil, testRule(t, msg, "options", "", nil)); err != nil ||
		msg.GetOptions().GetJavaPackage() != "from.body" || msg.GetOptions().GetJavaMultipleFiles() {
		t.Fatalf("query inside the body field must be ignored: %v, request %v", err, msg)
	}
}

func TestBodyFieldOfWellKnownRequest(t *testing.T) {
	for _, tc := range []struct {
		name, body, json string
		msg, want        proto.Message
	}{
		{"Value member", "bool_value", `true`, new(structpb.Value), structpb.NewBoolValue(true)},
		{"Value member JSON name", "stringValue", `"x"`, new(structpb.Value), structpb.NewStringValue("x")},
		{"wrapper value", "value", `"x"`, new(wrapperspb.StringValue), wrapperspb.String("x")},
		{"null leaves field unset", "value", `null`, new(wrapperspb.StringValue), new(wrapperspb.StringValue)},
		{"null Value member", "null_value", `null`, new(structpb.Value), structpb.NewNullValue()},
		{"null Value field", "values", `[null]`, new(structpb.ListValue), &structpb.ListValue{Values: []*structpb.Value{structpb.NewNullValue()}}},
		{"Struct fields", "fields", `{"a":1}`, new(structpb.Struct), &structpb.Struct{Fields: map[string]*structpb.Value{"a": structpb.NewNumberValue(1)}}},
		{"nested message field", "options", `{"javaPackage":"p"}`, new(descriptorpb.FileDescriptorProto), &descriptorpb.FileDescriptorProto{Options: &descriptorpb.FileOptions{JavaPackage: new("p")}}},
		{"nested scalar field", "options.java_package", `"p"`, new(descriptorpb.FileDescriptorProto), &descriptorpb.FileDescriptorProto{Options: &descriptorpb.FileOptions{JavaPackage: new("p")}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.json))
			if err := bindRequest(tc.msg, r, nil, testRule(t, tc.msg, tc.body, "", nil)); err != nil || !proto.Equal(tc.msg, tc.want) {
				t.Fatalf("request = %v, error %v; want %v", tc.msg, err, tc.want)
			}
		})
	}
	for _, tc := range []struct {
		name, body, json string
		msg              proto.Message
		code             codes.Code
	}{
		{"invalid wrapper value", "value", `{"not":"a string"}`, new(wrapperspb.StringValue), codes.InvalidArgument},
		{"other Value member", "string_value", `3`, new(structpb.Value), codes.InvalidArgument},
		{"field inside Timestamp", "seconds", `"1"`, new(timestamppb.Timestamp), codes.Unimplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.json))
			if err := bindRequest(tc.msg, r, nil, testRule(t, tc.msg, tc.body, "", nil)); status.Code(err) != tc.code {
				t.Fatalf("error = %v, want %v", err, tc.code)
			}
		})
	}
}

func TestBodyErrorMessages(t *testing.T) {
	for _, tc := range []struct{ body, field, detail string }{
		{"{", "", "invalid JSON request body"},
		{`{} {}`, "", "expected a single JSON request body"},
		{`{"name": 4}`, "", "invalid ProtoJSON request body"},
		{`4`, "options", "invalid ProtoJSON request body"},
		{" \n\t ", "", ""},
	} {
		msg := new(descriptorpb.FileDescriptorProto)
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
		err := bindRequest(msg, r, nil, testRule(t, msg, cmp.Or(tc.field, "*"), "", nil))
		if got := status.Convert(err).Message(); (err == nil) != (tc.detail == "") || (err != nil && got != tc.detail) {
			t.Errorf("body %q: error %v, want %q", tc.body, err, tc.detail)
		}
	}
}

// testRule compiles the binding rule for msg as a binding does, with the
// path captures named by the keys of path.
func testRule(t *testing.T, msg proto.Message, body, resume string, path map[string]string) bindRule {
	t.Helper()
	rule, err := compileRule(msg.ProtoReflect().Descriptor(), body, resume, slices.Collect(maps.Keys(path)))
	if err != nil {
		t.Fatal(err)
	}
	return rule
}

// A body field accepts exactly one JSON value, not text that becomes valid
// only inside the gateway's wrapper object.
func TestBodyFieldSingleValue(t *testing.T) {
	msg := new(descriptorpb.FileOptions)
	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`"p","java_outer_classname":"x"`))
	err := bindRequest(msg, r, nil, testRule(t, msg, "java_package", "", nil))
	if status.Code(err) != codes.InvalidArgument || msg.GetJavaPackage() != "" {
		t.Fatalf("error %v, request %v", err, msg)
	}
}

// Message values in the query ignore unknown fields, as the body does.
func TestQueryMessageUnknownField(t *testing.T) {
	msg := new(descriptorpb.FileDescriptorProto)
	r := httptest.NewRequest("GET", "/?options="+url.QueryEscape(`{"zzz":1,"javaPackage":"p"}`), nil)
	if err := bindRequest(msg, r, nil, testRule(t, msg, "", "", nil)); err != nil || msg.GetOptions().GetJavaPackage() != "p" {
		t.Fatalf("error %v, request %v", err, msg)
	}
}
