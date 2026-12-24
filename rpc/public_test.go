package rpc

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc/internal/outbound"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
)

type problemSource struct{ p *trans.Problem }

func (e problemSource) Error() string           { return "private diagnostic" }
func (e problemSource) Problem() *trans.Problem { return e.p }

type nativeStatus struct{ st *status.Status }

func (nativeStatus) Error() string                { return "private diagnostic" }
func (e nativeStatus) GRPCStatus() *status.Status { return e.st }
func (nativeStatus) HTTPStatus() int              { return 418 }

func TestPublicProblem(t *testing.T) {
	const domain, reason = "orders.example.com", "ORDER_NOT_FOUND"
	business := trans.Reason(domain, reason)
	err := errs.Wrap(Public(&http.MaxBytesError{Limit: 3}), "private context", business)
	public := Public(err)
	p, again := trans.Public(public), trans.Public(public)
	if p == again || p.Status != 413 || p.Code != trans.ResourceExhausted || p.Reason != reason || len(p.Details) != 1 {
		t.Fatalf("copies = %+v, %+v", p, again)
	}
	if !strings.Contains(public.Error(), "ResourceExhausted") {
		t.Fatalf("status error = %v", public)
	}
	p.Status = 200
	p.Details[0][0] = 'x'
	if again.Status != 413 || again.Details[0][0] != '{' || trans.Public(public).Details[0][0] != '{' {
		t.Fatal("mutating one problem changed another")
	}

	t.Run("custom HTTP details", func(t *testing.T) {
		source := problemSource{&trans.Problem{Status: 422, Code: trans.InvalidArgument, Message: "invalid",
			Details: []jsontext.Value{[]byte(`{"field":"order"}`)}}}
		err := Public(source)
		p := trans.Public(err)
		p.Details[0][0] = 'x'
		q := trans.Public(err)
		if q.Status != 422 || string(q.Details[0]) != `{"field":"order"}` {
			t.Fatalf("custom details = %+v", q)
		}
		// A failing handler never succeeds, even when its Problem is nil.
		if st := status.Convert(Public(problemSource{})); st.Code() != codes.Internal {
			t.Fatalf("nil custom problem = %v", st)
		}
	})

	t.Run("native status takes precedence", func(t *testing.T) {
		source := errs.Wrap(nativeStatus{status.New(codes.NotFound, "missing")}, "private", business)
		err := Public(source)
		p := trans.Public(err)
		if p.Status != 404 || p.Message != "missing" || p.Reason != reason || p.Domain != domain {
			t.Fatalf("native status = %+v", p)
		}
		if got := Public(nativeStatus{status.New(codes.OK, "")}); got != nil {
			t.Fatalf("OK status = %v", got)
		}
		if got := trans.Public(Public(nativeStatus{})); got.Status != 418 {
			t.Fatalf("nil gRPC status = %+v", got)
		}
	})

	t.Run("native details", func(t *testing.T) {
		st, err := status.New(codes.NotFound, "missing").WithDetails(
			&errdetails.ErrorInfo{Domain: "localhost", Reason: "INVALID_DOMAIN"},
			&errdetails.ErrorInfo{Domain: domain, Reason: reason},
		)
		if err != nil {
			t.Fatal(err)
		}
		p := trans.Public(Public(errs.Wrap(st.Err(), "private", business)))
		if p.Reason != reason || len(p.Details) != 2 {
			t.Fatalf("native details = %+v", p)
		}
		bad := st.Proto()
		bad.Details = append(bad.Details, &anypb.Any{TypeUrl: "example.test/unknown"})
		p = trans.Public(Public(status.FromProto(bad).Err()))
		if p.Status != 404 || p.Message != "missing" || p.Reason != reason || len(p.Details) != 2 {
			t.Fatalf("bad details = %+v", p)
		}
	})
}

func TestHTTPProblem(t *testing.T) {
	if p, err := HTTPProblem(nil); p != nil || err != nil {
		t.Fatalf("nil error = %+v, %v", p, err)
	}

	st, err := status.New(codes.InvalidArgument, "request failed").WithDetails(
		&errdetails.ErrorInfo{Domain: "orders.example.com", Reason: "ORDER_INVALID"},
	)
	if err != nil {
		t.Fatal(err)
	}
	p, err := HTTPProblem(st.Err())
	if err != nil || p.Status != 400 || p.Reason != "ORDER_INVALID" || len(p.Details) != 1 {
		t.Fatalf("valid details = %+v, %v", p, err)
	}

	bad := st.Proto()
	bad.Details = append(bad.Details, &anypb.Any{TypeUrl: "example.test/unknown"})
	original := status.FromProto(bad)
	// A filtered error can also preserve an HTTP status with no exact
	// canonical counterpart. It survives a detail that is left out, as do the
	// other details and the reason.
	filtered := publicStatus{status: original, httpCode: http.StatusUnprocessableEntity}
	p, err = HTTPProblem(filtered)
	if err == nil || !strings.Contains(err.Error(), "example.test/unknown") || p.Status != 422 || p.Code != trans.InvalidArgument ||
		p.Message != "request failed" || len(p.Details) != 1 || p.Domain != "orders.example.com" || p.Reason != "ORDER_INVALID" {
		t.Fatalf("invalid details = %+v, %v", p, err)
	}

	untrusted := Upstream(original.Err(), nil)
	p, err = HTTPProblem(untrusted)
	if err != nil || p.Status != 400 || p.Message != "Bad Request" || len(p.Details) != 0 {
		t.Fatalf("untrusted upstream = %+v, %v", p, err)
	}
}

func TestUpstream(t *testing.T) {
	err := status.Error(codes.Unavailable, "private backend address")
	for _, tc := range []struct {
		name, message string
		err           error
		trailer       metadata.MD
	}{
		{"trusted", "private backend address", err, metadata.Pairs(publicStatusKey, "1")},
		{"masked", "Service Unavailable", err, nil},
		{"canceled", "Canceled", status.Error(codes.Canceled, "private"), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := Upstream(tc.err, tc.trailer)
			if !errors.Is(upstream, tc.err) || upstream.Error() != tc.err.Error() || status.Code(upstream) != status.Code(tc.err) {
				t.Fatalf("diagnostic and code = %v", upstream)
			}
			public := Public(fmt.Errorf("transport: %w", upstream))
			if st := status.Convert(public); st.Message() != tc.message || len(st.Details()) != 0 {
				t.Fatalf("public status = %v", st)
			}
		})
	}
	if Upstream(nil, nil) != nil {
		t.Fatal("Upstream on nil")
	}
	if err := Public(Upstream(nativeStatus{status.New(codes.OK, "")}, nil)); err != nil {
		t.Fatalf("unmarked OK status = %v", err)
	}
	// A gateway's Upstream keeps the code that the default client
	// interceptors would replace, but not one chosen by middleware.
	notFound := status.Error(codes.NotFound, "private row")
	for _, tc := range []struct {
		err     error
		trailer metadata.MD
		want    *status.Status
	}{
		{outbound.Error{Err: notFound}, nil, status.New(codes.NotFound, "Not Found")},
		{outbound.Error{Err: notFound}, metadata.Pairs(publicStatusKey, "1"), status.Convert(notFound)},
		{outbound.Error{Err: notFound, Public: codes.Unavailable}, nil, status.New(codes.Unavailable, "Service Unavailable")},
	} {
		if st := status.Convert(Public(Upstream(tc.err, tc.trailer))); st.Code() != tc.want.Code() || st.Message() != tc.want.Message() {
			t.Errorf("Upstream(%v) = %v, want %v", tc.err, st, tc.want)
		}
	}
	limited := Upstream(Public(&http.MaxBytesError{Limit: 3}), nil)
	if p := trans.Public(Public(limited)); p.Status != http.StatusRequestEntityTooLarge {
		t.Fatalf("masked body limit = %+v", p)
	}
}

func TestInterceptorsAndOptions(t *testing.T) {
	h := new(countStats)
	options := Options{
		StatsHandlers: []stats.Handler{h},
		UnaryInterceptors: []grpc.UnaryServerInterceptor{
			func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
				return next(ctx, req)
			},
		},
		StreamInterceptors: []grpc.StreamServerInterceptor{
			func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, next grpc.StreamHandler) error {
				return next(srv, stream)
			},
		},
	}
	ep := NewEndpoint("127.0.0.1:0", options)
	t.Cleanup(func() { _ = ep.Close() })
	if got := ep.Options(); len(got.UnaryInterceptors) != 1 || len(got.StreamInterceptors) != 1 ||
		len(got.StatsHandlers) != 1 || got.StatsHandlers[0] != h {
		t.Fatalf("Options = %+v", got)
	}
	unary, stream := options.Interceptors()
	_, err := unary(t.Context(), nil, new(grpc.UnaryServerInfo), func(context.Context, any) (any, error) {
		panic("private unary diagnostic")
	})
	if status.Code(err) != codes.Internal || strings.Contains(err.Error(), "private") {
		t.Fatalf("unary recovery = %v", err)
	}
	ss := &interceptedStream{ctx: t.Context()}
	if err := stream(nil, ss, new(grpc.StreamServerInfo), func(any, grpc.ServerStream) error {
		panic("private stream diagnostic")
	}); status.Code(err) != codes.Internal || strings.Contains(err.Error(), "private") ||
		len(ss.trailer.Get(publicStatusKey)) != 1 {
		t.Fatalf("stream recovery = %v, trailer = %v", err, ss.trailer)
	}
}

type interceptedStream struct {
	grpc.ServerStream
	ctx     context.Context
	trailer metadata.MD
}

func (s *interceptedStream) Context() context.Context { return s.ctx }
func (s *interceptedStream) SetTrailer(md metadata.MD) {
	s.trailer = md
}

func TestMetadataCarrier(t *testing.T) {
	md := make(MetadataCarrier)
	md.Set("Traceparent", "first")
	md.Set("traceparent", "second")
	if md.Get("Traceparent") != "second" || md.Get("missing") != "" || !slices.Equal(md.Keys(), []string{"traceparent"}) {
		t.Fatalf("carrier = %v", md)
	}
}

// The outermost explicit trans.Status wins for gRPC as it does for HTTP,
// over a native status further in, and never the other way round.
func TestPublicExplicitStatusOverNative(t *testing.T) {
	native := status.Error(codes.Unavailable, "dial tcp 10.0.0.7:443: connection refused")
	hidden := errs.New("private", trans.Status(trans.NotFound), errs.Public.Attr("private message"))
	notFound := []slog.Attr{trans.Status(trans.NotFound), errs.Public.Attr("order not found")}
	wrap := func(err error, attrs ...slog.Attr) error { return errs.Wrap(err, "load order", attrs...) }
	for _, tc := range []struct {
		name    string
		err     error
		code    codes.Code
		message string
	}{
		{"status outside native", wrap(native, notFound...), codes.NotFound, "order not found"},
		{"status outside a plain wrapper", fmt.Errorf("handler: %w", wrap(fmt.Errorf("call: %w", native), notFound...)), codes.NotFound, "order not found"},
		{"status outside outbound", wrap(outbound.Error{Err: status.Error(codes.PermissionDenied, "private")}, notFound...), codes.NotFound, "order not found"},
		{"status outside a public status", wrap(Public(errs.New("x", trans.Status(trans.Aborted), errs.Public.Attr("try again"))), notFound...), codes.Aborted, "try again"},
		{"no status", wrap(native), codes.Unavailable, "dial tcp 10.0.0.7:443: connection refused"},
		{"invalid status", wrap(native, trans.Status(trans.Code(99))), codes.Unavailable, "dial tcp 10.0.0.7:443: connection refused"},
		{"OK status", wrap(native, trans.Status(trans.OK)), codes.Unavailable, "dial tcp 10.0.0.7:443: connection refused"},
		{"status behind upstream", wrap(Upstream(hidden, nil)), codes.NotFound, "Not Found"},
		{"same status outside upstream", wrap(Upstream(hidden, nil), trans.Status(trans.NotFound)), codes.NotFound, "Not Found"},
		{"native first in a join", errors.Join(native, hidden), codes.Unavailable, "dial tcp 10.0.0.7:443: connection refused"},
		{"status first in a join", errors.Join(hidden, native), codes.NotFound, "private message"},
		{"status in a later branch", errors.Join(errors.New("plain"), wrap(native, notFound...)), codes.NotFound, "order not found"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := status.Convert(Public(tc.err))
			if st.Code() != tc.code || st.Message() != tc.message {
				t.Fatalf("Public = %v", st)
			}
			p, err := HTTPProblem(tc.err)
			if err != nil || p.Code != trans.Code(tc.code) || p.Message != tc.message {
				t.Fatalf("HTTPProblem = %+v, %v", p, err)
			}
			// Where the explicit status wins, trans.Public agrees.
			if explicitStatus(tc.err) {
				if hp := trans.Public(tc.err); hp.Code != trans.Code(tc.code) || hp.Message != tc.message {
					t.Fatalf("trans.Public = %+v", hp)
				}
			}
		})
	}
}

// Options.Logger receives recovered panics.
func TestRecoverLogger(t *testing.T) {
	var logs strings.Builder
	options := Options{Logger: slog.New(slog.NewTextHandler(&logs, nil))}
	unary, stream := options.Interceptors()
	if _, err := unary(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: "/a.B/C"}, func(context.Context, any) (any, error) { panic("handler") }); status.Code(err) != codes.Internal {
		t.Fatal(err)
	}
	if err := stream(nil, &interceptedStream{ctx: t.Context()}, &grpc.StreamServerInfo{FullMethod: "/a.B/D"}, func(any, grpc.ServerStream) error { panic("stream handler") }); status.Code(err) != codes.Internal {
		t.Fatal(err)
	}
	if strings.Count(logs.String(), "grpc handler panic") != 2 || !strings.Contains(logs.String(), "/a.B/D") {
		t.Fatalf("logs = %s", logs.String())
	}
}
