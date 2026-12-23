package rest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/luminyra/trans/rest/internal/fieldpath"
	"github.com/luminyra/trans/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// HTTPOption configures a [Unary], [ServerStream], [ClientStream] or [SSE]
// binding.
type HTTPOption struct{ apply func(*httpOptions) }

type httpOptions struct {
	body, responseBody string
	resume             string
	requireBody        bool // set by ClientStream
}

func applyOptions(opts []HTTPOption) httpOptions {
	var o httpOptions
	for _, opt := range opts {
		opt.apply(&o)
	}
	return o
}

// Resume writes the browser's Last-Event-ID into field, a dotted request
// field path, so an [SSE] subscription can replay what the browser missed.
// It applies only to SSE bindings.
func Resume(field string) HTTPOption {
	return HTTPOption{func(o *httpOptions) { o.resume = field }}
}

// splitPattern splits "METHOD /path" as http.ServeMux patterns do.
func splitPattern(pattern string) (method, path string, err error) {
	method, path, ok := strings.Cut(pattern, " ")
	if !ok || method == "" {
		return "", pattern, errors.New(`pattern is not "METHOD /path"`)
	}
	return method, strings.TrimLeft(path, " "), nil
}

// newPatternBinding parses pattern into a binding. A binding whose method
// must be want reports any other method as its error.
func newPatternBinding(pattern, want string, adapter adapterKind, handle func(*Gateway, http.ResponseWriter, *http.Request, map[string]string)) Binding {
	method, path, err := splitPattern(pattern)
	if err != nil {
		return Binding{path: pattern, err: err}
	}
	b := newBinding(method, path, adapter, handle)
	if want != "" && method != want && b.err == nil {
		b.err = fmt.Errorf("pattern method must be %s", want)
	}
	return b
}

// Body decodes the request body into field, a dotted request field path, or
// into the whole request when field is "*", as google.api.http body does.
// Without Body, the request is filled from the path and query only. When
// the field, or the request, is a google.api.HttpBody, the body is stored
// as is with its media type.
func Body(field string) HTTPOption {
	return HTTPOption{func(o *httpOptions) { o.body = field }}
}

// ResponseBody returns field, a dotted response field path, instead of the
// whole response, as google.api.http response_body does. When the field, or
// the response, is a google.api.HttpBody, its data is the response body.
func ResponseBody(field string) HTTPOption {
	return HTTPOption{func(o *httpOptions) { o.responseBody = field }}
}

// httpRoute is what the HTTP bindings resolve once from their options.
type httpRoute struct {
	rule           bindRule
	responseFields []protoreflect.FieldDescriptor // nil for the whole response
	rawResponse    bool                           // the response body is a google.api.HttpBody
	types          typeResolver                   // resolves Any; nil for the global types
}

// newHTTPBinding parses pattern and the options against the request and
// response messages and returns a binding that calls handle.
func newHTTPBinding(pattern string, opts []HTTPOption, request, response protoreflect.MessageDescriptor, types typeResolver,
	handle func(*httpRoute, *Gateway, http.ResponseWriter, *http.Request, map[string]string)) Binding {
	o := applyOptions(opts)
	rt := &httpRoute{types: types}
	b := newPatternBinding(pattern, "", noAdapter, func(g *Gateway, w http.ResponseWriter, r *http.Request, params map[string]string) {
		handle(rt, g, w, r, params)
	})
	switch {
	case b.err != nil:
	case o.resume != "":
		b.err = errors.New("Resume applies only to SSE bindings")
	case o.requireBody && o.body == "":
		b.err = errors.New("a client stream requires Body")
	default:
		rt.rule, b.err = compileRule(request, o.body, "", b.pattern.Fields())
		rt.rule.types = types
	}
	if b.err == nil && o.responseBody != "" && o.responseBody != "*" {
		if rt.responseFields = fieldpath.Lookup(response, o.responseBody); len(rt.responseFields) == 0 {
			b.err = fmt.Errorf("unknown HTTP response body field %q", o.responseBody)
		}
	}
	rt.rawResponse = selectsHTTPBody(response, rt.responseFields)
	return b
}

// readBodyFirst checks the media type and size of a single request body
// before the request is bound.
func (rt *httpRoute) readBodyFirst(g *Gateway, w http.ResponseWriter, r *http.Request) error {
	if rt.rule.body == "" || r.Body == nil || r.ContentLength == 0 {
		return nil
	}
	if err := checkMediaType(r, rt.rule.rawBody, false); err != nil {
		return err
	}
	if limit := g.opts.maxRequestBytes(); limit > 0 {
		if r.ContentLength > limit {
			return newHTTPStatusError(http.StatusRequestEntityTooLarge)
		}
		r.Body = http.MaxBytesReader(w, r.Body, limit)
	}
	return nil
}

// encode returns the response body of msg: its HttpBody data, or JSON.
func (rt *httpRoute) encode(msg proto.Message) (contentType string, data []byte, err error) {
	if rt.rawResponse {
		contentType, data = getHTTPBody(msg.ProtoReflect(), rt.responseFields)
		return contentType, data, nil
	}
	data, err = marshalResponse(msg, rt.responseFields, rt.types)
	return "application/json", data, err
}

// writeResponse writes a complete response.
func (rt *httpRoute) writeResponse(g *Gateway, w http.ResponseWriter, r *http.Request, msg proto.Message) {
	contentType, data, err := rt.encode(msg)
	if err != nil {
		g.WriteError(w, r, status.Error(codes.Internal, "could not encode response"))
		return
	}
	defer g.boundWrite(w, r)()
	switch {
	case rt.rawResponse:
		startRaw(w, contentType, len(data))
		_, _ = w.Write(data)
	default:
		writeJSON(w, http.StatusOK, data)
	}
}

// Unary binds an HTTP/JSON route to a generated unary client method. pattern
// is an HTTP method and a google.api.http path template separated by a
// space, as in "GET /v1/jobs/{id}". The request is filled from the path, the
// query and, with [Body], the request body.
func Unary[In, Out any, Request Message[In], Response Message[Out]](
	pattern string,
	call func(context.Context, Request, ...grpc.CallOption) (Response, error),
	opts ...HTTPOption,
) Binding {
	return unaryBinding(pattern, opts, Request(new(In)).ProtoReflect().Descriptor(), Response(new(Out)).ProtoReflect().Descriptor(), nil,
		func() proto.Message { return Request(new(In)) },
		func(ctx context.Context, req proto.Message, opts []grpc.CallOption) (proto.Message, error) {
			return call(ctx, req.(Request), opts...)
		})
}

// unaryCall makes one unary RPC with req and returns its response.
type unaryCall func(ctx context.Context, req proto.Message, opts []grpc.CallOption) (proto.Message, error)

// unaryBinding is [Unary] for any message type: newRequest returns an empty
// request, and call makes the RPC. Dynamic bindings use it as well.
func unaryBinding(pattern string, opts []HTTPOption, request, response protoreflect.MessageDescriptor, types typeResolver,
	newRequest func() proto.Message, call unaryCall) Binding {
	return newHTTPBinding(pattern, opts, request, response, types,
		func(rt *httpRoute, g *Gateway, w http.ResponseWriter, r *http.Request, params map[string]string) {
			if err := rt.readBodyFirst(g, w, r); err != nil {
				g.WriteError(w, r, err)
				return
			}
			ctx, cancel, err := unaryContext(r, g.opts.UnaryTimeout)
			if err != nil {
				g.WriteError(w, r, err)
				return
			}
			defer cancel()
			r = r.WithContext(ctx)
			req := newRequest()
			stop := g.interruptBody(ctx, w, r)
			err = bindRequest(req, r, params, rt.rule)
			stop()
			if err != nil {
				g.WriteError(w, r, err)
				return
			}
			var header, trailer metadata.MD
			resp, err := call(g.outgoing(ctx, r), req, g.headerOptions(&header, &trailer))
			if err != nil {
				g.copyHeaders(w, header, trailer)
				g.WriteError(w, r, rpc.Upstream(err, trailer))
				return
			}
			g.copyHeaders(w, header)
			rt.writeResponse(g, w, r, resp)
		})
}

// unaryContext applies the configured timeout and a Grpc-Timeout header,
// whichever is shorter. A zero Grpc-Timeout expires at once, as in gRPC.
// Without either, the context is still canceled by the returned function.
func unaryContext(r *http.Request, timeout time.Duration) (context.Context, context.CancelFunc, error) {
	bounded := timeout > 0
	if v := r.Header.Get("Grpc-Timeout"); v != "" {
		d, ok := parseGRPCTimeout(v)
		if !ok {
			return nil, nil, violation("INVALID_FORMAT", "Grpc-Timeout", "has an invalid format")
		}
		if !bounded || d < timeout {
			timeout, bounded = d, true
		}
	}
	if !bounded {
		ctx, cancel := context.WithCancel(r.Context())
		return ctx, cancel, nil
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	return ctx, cancel, nil
}

// boundWrite belongs to the layer that actually writes the response. When
// net/http owns the deadline we can interrupt a stalled write at expiry,
// but setting an absolute deadline up front could extend the server's.
func (g *Gateway) boundWrite(w http.ResponseWriter, r *http.Request) func() {
	timeout := 10 * time.Second
	if g != nil && g.opts.ResponseWriteTimeout > 0 {
		timeout = g.opts.ResponseWriteTimeout
	}
	deadline := time.Now().Add(timeout)
	rc := http.NewResponseController(w)
	if r != nil {
		if d, ok := r.Context().Deadline(); ok && d.After(time.Now()) {
			deadline = d
		}
		if srv, _ := r.Context().Value(http.ServerContextKey).(*http.Server); srv != nil && srv.WriteTimeout > 0 {
			done := make(chan struct{})
			timer := time.AfterFunc(time.Until(deadline), func() { defer close(done); _ = rc.SetWriteDeadline(time.Now()) })
			return func() {
				_ = rc.Flush()
				if !timer.Stop() {
					<-done
				}
			}
		}
	}
	if rc.SetWriteDeadline(deadline) != nil {
		return func() {}
	}
	return func() { _ = rc.Flush(); _ = rc.SetWriteDeadline(time.Time{}) }
}

// interruptBody interrupts blocked body reads even on cancellation. Only
// clear a live deadline that this call installed on an unbounded server.
func (g *Gateway) interruptBody(ctx context.Context, w http.ResponseWriter, r *http.Request) func() {
	rc := http.NewResponseController(w)
	deadline, ok := ctx.Deadline()
	if !ok {
		timeout := g.opts.BodyReadTimeout
		if timeout <= 0 {
			timeout = 30 * time.Second
		}
		deadline = time.Now().Add(timeout)
	}
	srv, _ := r.Context().Value(http.ServerContextKey).(*http.Server)
	owns := (srv == nil || srv.ReadTimeout <= 0) && rc.SetReadDeadline(deadline) == nil
	watch, cancel := context.WithDeadline(ctx, deadline)
	done := make(chan struct{})
	stop := context.AfterFunc(watch, func() { defer close(done); _ = rc.SetReadDeadline(time.Now()) })
	return func() {
		stopped := stop()
		cancel()
		if !stopped {
			<-done
		}
		if stopped && time.Now().Before(deadline) {
			if owns {
				_ = rc.SetReadDeadline(time.Time{})
			}
		} else if r.ProtoMajor == 1 {
			w.Header().Set("Connection", "close")
		}
	}
}

// parseGRPCTimeout parses the gRPC wire format: at most eight digits and a
// unit of H, M, S, m (milliseconds), u (microseconds) or n (nanoseconds).
func parseGRPCTimeout(v string) (time.Duration, bool) {
	if len(v) < 2 || len(v) > 9 {
		return 0, false
	}
	var unit time.Duration
	switch v[len(v)-1] {
	case 'H':
		unit = time.Hour
	case 'M':
		unit = time.Minute
	case 'S':
		unit = time.Second
	case 'm':
		unit = time.Millisecond
	case 'u':
		unit = time.Microsecond
	case 'n':
		unit = time.Nanosecond
	default:
		return 0, false
	}
	n, err := strconv.ParseUint(v[:len(v)-1], 10, 64)
	if err != nil {
		return 0, false
	}
	if n > uint64(math.MaxInt64/unit) {
		return math.MaxInt64, true // Longer than any deadline can express.
	}
	return time.Duration(n) * unit, true
}

// writeJSON writes a complete response. Its length keeps the flush in
// boundWrite from splitting it into chunks, and into two writes.
func writeJSON(w http.ResponseWriter, statusCode int, data []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(statusCode)
	_, _ = w.Write(data)
}
