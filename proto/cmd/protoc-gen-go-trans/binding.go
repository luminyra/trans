package main

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/luminyra/trans/proto/internal/fieldpath"
	transv1 "github.com/luminyra/trans/proto/trans/v1"
	"github.com/luminyra/trans/rest/route"
	"google.golang.org/genproto/googleapis/api/annotations"
	"google.golang.org/protobuf/compiler/protogen"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type routeSpec struct {
	method, path, body, responseBody string
	pattern                          route.Template
}

type binding struct {
	method *protogen.Method
	http   []routeSpec // google.api.http routes.
	stream *routeSpec  // The trans.v1.sse or trans.v1.ws route.
	sse    *transv1.SSEBinding
	ws     *transv1.WebSocketBinding
	id     *protogen.Field
}

func newRoute(method, path string) (routeSpec, error) {
	pattern, err := route.Compile(path)
	if err != nil {
		return routeSpec{}, err
	}
	return routeSpec{method: method, path: path, pattern: pattern}, nil
}

func readBinding(m *protogen.Method) (binding, error) {
	b := binding{method: m}
	options := m.Desc.Options()
	if proto.HasExtension(options, transv1.E_Sse) {
		b.sse = proto.GetExtension(options, transv1.E_Sse).(*transv1.SSEBinding)
	}
	if proto.HasExtension(options, transv1.E_Ws) {
		b.ws = proto.GetExtension(options, transv1.E_Ws).(*transv1.WebSocketBinding)
	}
	if proto.HasExtension(options, annotations.E_Http) {
		if err := b.readHTTP(proto.GetExtension(options, annotations.E_Http).(*annotations.HttpRule)); err != nil {
			return b, err
		}
	}
	switch {
	case b.sse != nil && b.ws != nil:
		return b, errors.New("choose one of trans.v1.sse and trans.v1.ws")
	case b.sse != nil:
		if m.Desc.IsStreamingClient() || !m.Desc.IsStreamingServer() {
			return b, errors.New("trans.v1.sse requires a server-streaming RPC")
		}
		if b.sse.IdField != "" {
			field, err := stringField(m.Output, b.sse.IdField)
			if err != nil {
				return b, fmt.Errorf("id_field: %w", err)
			}
			b.id = field
		}
	case b.ws != nil:
		if !m.Desc.IsStreamingClient() || !m.Desc.IsStreamingServer() {
			return b, errors.New("trans.v1.ws requires a bidirectional RPC")
		}
	default:
		return b, nil
	}
	path := b.sse.GetPath()
	if b.ws != nil {
		path = b.ws.Path
	}
	r, err := newRoute("GET", path)
	if err != nil {
		return b, err
	}
	if err := b.checkStreamPath(r); err != nil {
		return b, err
	}
	b.stream = &r
	return b, nil
}

// readHTTP reads the google.api.http routes of a unary, server-streaming or
// client-streaming RPC. Bidirectional RPCs need trans.v1.ws, because HTTP/1.1
// cannot interleave a request and its response.
func (b *binding) readHTTP(rule *annotations.HttpRule) error {
	m := b.method
	if m.Desc.IsStreamingClient() && m.Desc.IsStreamingServer() {
		return errors.New("google.api.http cannot bind a bidirectional RPC; use trans.v1.ws")
	}
	for i, item := range append([]*annotations.HttpRule{rule}, rule.GetAdditionalBindings()...) {
		if i > 0 && len(item.GetAdditionalBindings()) > 0 {
			return errors.New("nested google.api.http additional_bindings are invalid")
		}
		r, err := httpRoute(item)
		if err != nil {
			return err
		}
		r.body, r.responseBody = item.GetBody(), item.GetResponseBody()
		if m.Desc.IsStreamingClient() && r.body == "" {
			return fmt.Errorf("client-streaming route %q requires a google.api.http body", r.path)
		}
		if err := validateHTTPFields(m, r); err != nil {
			return err
		}
		b.http = append(b.http, r)
	}
	return nil
}

// bound reports whether the RPC has any browser binding.
func (b binding) bound() bool { return len(b.http) > 0 || b.stream != nil }

// routes returns every route of the binding.
func (b binding) routes() []routeSpec {
	if b.stream == nil {
		return b.http
	}
	return append(b.http[:len(b.http):len(b.http)], *b.stream)
}

// checkStreamPath checks a stream route as rest checks it at registration:
// an SSE path binds request fields as HTTP paths do, and
// a WebSocket path is static, since its RPC starts without a request.
func (b binding) checkStreamPath(r routeSpec) error {
	if b.ws != nil {
		if strings.Contains(r.path, "*") || len(r.pattern.Fields()) > 0 {
			return fmt.Errorf("unsupported variable in WebSocket route %q", r.path)
		}
		return nil
	}
	var resume []protoreflect.FieldDescriptor
	if name := b.sse.GetResumeField(); name != "" {
		resume = fieldpath.Lookup(b.method.Input.Desc, name)
		if !stringPath(resume) {
			return fmt.Errorf("resume_field: %s.%s must be a singular string field", b.method.Input.Desc.FullName(), name)
		}
	}
	for _, name := range r.pattern.Fields() {
		fields := fieldpath.Lookup(b.method.Input.Desc, name)
		if err := route.CheckPathField(fields); err != nil {
			return fmt.Errorf("path field %q on %s: %w", name, b.method.Input.Desc.FullName(), err)
		}
		if slices.Equal(fields, resume) {
			return fmt.Errorf("duplicate binding for path field %q", name)
		}
	}
	return nil
}

// stringPath reports whether a field path ends in a singular string field.
func stringPath(fields []protoreflect.FieldDescriptor) bool {
	if len(fields) == 0 {
		return false
	}
	f := fields[len(fields)-1]
	return !f.IsList() && !f.IsMap() && f.Kind() == protoreflect.StringKind
}

// validateHTTPFields checks the fields of an HTTP route with the rules
// that rest applies when it registers the binding.
func validateHTTPFields(method *protogen.Method, r routeSpec) error {
	for _, name := range r.pattern.Fields() {
		if err := route.CheckPathField(fieldpath.Lookup(method.Input.Desc, name)); err != nil {
			return fmt.Errorf("path field %q: %w", name, err)
		}
	}
	if r.body != "" && r.body != "*" && fieldpath.Lookup(method.Input.Desc, r.body) == nil {
		return fmt.Errorf("unknown HTTP request body field %q", r.body)
	}
	if r.responseBody != "" && r.responseBody != "*" && fieldpath.Lookup(method.Output.Desc, r.responseBody) == nil {
		return fmt.Errorf("unknown HTTP response body field %q", r.responseBody)
	}
	return nil
}

func stringField(message *protogen.Message, name string) (*protogen.Field, error) {
	fields := fieldpath.Lookup(message.Desc, name)
	if len(fields) == 1 && fields[0].Kind() == protoreflect.StringKind && !fields[0].IsList() {
		return message.Fields[fields[0].Index()], nil
	}
	return nil, fmt.Errorf("%s.%s must be a singular string field", message.Desc.FullName(), name)
}

func httpRoute(rule *annotations.HttpRule) (routeSpec, error) {
	switch p := rule.GetPattern().(type) {
	case *annotations.HttpRule_Get:
		return newRoute("GET", p.Get)
	case *annotations.HttpRule_Put:
		return newRoute("PUT", p.Put)
	case *annotations.HttpRule_Post:
		return newRoute("POST", p.Post)
	case *annotations.HttpRule_Delete:
		return newRoute("DELETE", p.Delete)
	case *annotations.HttpRule_Patch:
		return newRoute("PATCH", p.Patch)
	case *annotations.HttpRule_Custom:
		method := p.Custom.GetKind()
		switch _, err := http.NewRequest(method, "/", nil); {
		case method == "*":
			// The gateway matches one method per route.
			return routeSpec{}, errors.New(`custom HTTP method "*" is not supported; declare each method`)
		case err != nil || method == "":
			return routeSpec{}, fmt.Errorf("invalid custom HTTP method %q", method)
		case method != strings.ToUpper(method):
			// HTTP methods are case-sensitive; the gateway compares them exactly.
			return routeSpec{}, fmt.Errorf("custom HTTP method %q must be uppercase", method)
		}
		return newRoute(method, p.Custom.GetPath())
	default:
		return routeSpec{}, errors.New("missing google.api.http pattern")
	}
}
