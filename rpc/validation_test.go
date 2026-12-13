package rpc

import (
	"context"
	"encoding/json/v2"
	"errors"
	"io"
	"reflect"
	"testing"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
	"github.com/luminyra/veto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type validationInput struct {
	name, email string
	calls       int
	failure     error
}

func (r *validationInput) Validate() error {
	r.calls++
	if r.failure != nil {
		return r.failure
	}
	return veto.All(veto.Field("name", r.name, veto.Required), veto.Field("email", r.email, veto.Email))
}

func TestUnaryValidation(t *testing.T) {
	ordinary := errors.New("private failure")
	for _, tc := range []struct {
		name        string
		req         any
		code        codes.Code
		wantHandler bool
	}{
		{"valid", &validationInput{name: "Ada", email: "ada@example.com"}, codes.OK, true},
		{"invalid", &validationInput{email: "ada@"}, codes.InvalidArgument, false},
		{"ordinary", &validationInput{failure: ordinary}, codes.InvalidArgument, false},
		{"explicit status", &validationInput{failure: errs.New("closed", trans.Status(trans.FailedPrecondition))}, codes.FailedPrecondition, false},
		{"gRPC status", &validationInput{failure: status.Error(codes.OutOfRange, "page")}, codes.OutOfRange, false},
		{"problem", &validationInput{failure: problemSource{&trans.Problem{Status: 409, Code: trans.Aborted, Message: "retry"}}}, codes.Aborted, false},
		{"no validator", struct{}{}, codes.OK, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			unary, _ := (Options{}).Interceptors()
			called := false
			_, err := unary(t.Context(), tc.req, &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) {
				called = true
				return nil, nil
			})
			if status.Code(err) != tc.code || called != tc.wantHandler {
				t.Fatalf("error = %v, handler = %v", err, called)
			}
			if tc.name == "ordinary" {
				st := status.Convert(err)
				if st.Message() != "request is invalid" || !errors.Is(validate(tc.req), ordinary) {
					t.Fatalf("ordinary error = %v", err)
				}
				if p, _ := HTTPProblem(err); p.Status != 400 || p.Message != "request is invalid" {
					t.Fatalf("HTTP problem = %+v", p)
				}
			}
		})
	}
}

type validationStream struct {
	grpc.ServerStream
	context  context.Context
	trailer  metadata.MD
	received int
}

func (s *validationStream) Context() context.Context  { return s.context }
func (s *validationStream) SetTrailer(md metadata.MD) { s.trailer = md }

func (s *validationStream) RecvMsg(msg any) error {
	s.received++
	req := msg.(*validationInput)
	switch s.received {
	case 1:
		*req = validationInput{name: "Ada", email: "ada@example.com"}
	case 2:
		*req = validationInput{email: "ada@"}
	default:
		return io.EOF
	}
	return nil
}

func TestStreamingValidation(t *testing.T) {
	_, stream := (Options{}).Interceptors()
	ss := &validationStream{context: t.Context()}
	err := stream(nil, ss, &grpc.StreamServerInfo{IsClientStream: true}, func(_ any, s grpc.ServerStream) error {
		var req validationInput
		if err := s.RecvMsg(&req); err != nil || req.calls != 1 {
			t.Fatalf("first message: %+v, %v", req, err)
		}
		err := s.RecvMsg(&req)
		if req.calls != 1 || err == nil {
			t.Fatalf("second message: %+v, %v", req, err)
		}
		return err
	})
	st := status.Convert(err)
	if st.Code() != codes.InvalidArgument || len(st.Details()) != 1 || ss.received != 2 {
		t.Fatalf("stream status = %v, received = %d", st, ss.received)
	}
	if p, err := HTTPProblem(Upstream(err, ss.trailer)); err != nil || len(p.Details) != 1 {
		t.Fatalf("forwarded problem = %+v, %v", p, err)
	}
	ss.received = 2
	if err := (validatingStream{ss}).RecvMsg(new(validationInput)); err != io.EOF {
		t.Fatalf("end of stream = %v", err)
	}
}

func TestAuthenticationBeforeValidation(t *testing.T) {
	opts := Options{
		UnaryInterceptors: []grpc.UnaryServerInterceptor{
			func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
				return nil, status.Error(codes.Unauthenticated, "login required")
			},
		},
		StreamInterceptors: []grpc.StreamServerInterceptor{
			func(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
				return status.Error(codes.Unauthenticated, "login required")
			},
		},
	}
	unary, stream := opts.Interceptors()
	req := &validationInput{}
	_, err := unary(t.Context(), req, &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) {
		t.Fatal("handler ran")
		return nil, nil
	})
	if req.calls != 0 || status.Code(err) != codes.Unauthenticated {
		t.Fatalf("validation calls = %d, status = %v", req.calls, err)
	}
	ss := &validationStream{context: t.Context()}
	if err := stream(nil, ss, &grpc.StreamServerInfo{}, func(any, grpc.ServerStream) error {
		t.Fatal("stream handler ran")
		return nil
	}); status.Code(err) != codes.Unauthenticated || ss.received != 0 {
		t.Fatalf("received = %d, status = %v", ss.received, err)
	}
}

func TestPublicValidationDetails(t *testing.T) {
	validation := (&validationInput{email: "ada@"}).Validate()
	err := errs.Wrap(validation, "private", trans.Reason("accounts.example.com", "INVALID_SIGNUP"))
	st := status.Convert(Public(err))
	details := st.Details()
	if st.Code() != codes.InvalidArgument || st.Message() != validation.Error() || len(details) != 2 {
		t.Fatalf("status = %v", st)
	}
	bad, ok := details[0].(*errdetails.BadRequest)
	want := []*errdetails.BadRequest_FieldViolation{
		{Field: "name", Description: "is required", Reason: "REQUIRED"},
		{Field: "email", Description: "must be an email address", Reason: "EMAIL"},
	}
	if !ok || len(bad.FieldViolations) != len(want) {
		t.Fatalf("BadRequest = %v", details[0])
	}
	for i, got := range bad.FieldViolations {
		if got.Field != want[i].Field || got.Reason != want[i].Reason || got.Description != want[i].Description {
			t.Fatalf("violation %d = %v", i, got)
		}
	}
	info, ok := details[1].(*errdetails.ErrorInfo)
	if !ok || info.Domain != "accounts.example.com" || info.Reason != "INVALID_SIGNUP" {
		t.Fatalf("ErrorInfo = %v", details[1])
	}

	for _, candidate := range []error{err, Upstream(st.Err(), metadata.Pairs(publicStatusKey, "1"))} {
		p, convertErr := HTTPProblem(candidate)
		if convertErr != nil {
			t.Fatal(convertErr)
		}
		var httpJSON, rpcJSON any
		plain, plainErr := trans.Public(err).MarshalJSON()
		wire, wireErr := p.MarshalJSON()
		if plainErr != nil || wireErr != nil || json.Unmarshal(plain, &httpJSON) != nil ||
			json.Unmarshal(wire, &rpcJSON) != nil || !reflect.DeepEqual(httpJSON, rpcJSON) {
			t.Fatalf("plain = %s, RPC = %s", plain, wire)
		}
	}
	p, err := HTTPProblem(Upstream(st.Err(), nil))
	if err != nil || p.Status != 400 || len(p.Details) != 0 {
		t.Fatalf("untrusted upstream = %+v, %v", p, err)
	}
	explicit := problemSource{&trans.Problem{Status: 418, Code: trans.InvalidArgument, Message: "custom"}}
	if p, err := HTTPProblem(errors.Join(validation, explicit)); err != nil || p.Status != 418 || p.Message != "custom" {
		t.Fatalf("custom problem = %+v, %v", p, err)
	}
}

func TestPublicExplicitStatus(t *testing.T) {
	validation := (&validationInput{email: "ada@"}).Validate()
	for _, tc := range []struct {
		name string
		err  error
		code codes.Code
		http int
	}{
		{"validation", errs.Wrap(validation, "import row", trans.Status(trans.Internal)), codes.Internal, 500},
		{"context", errs.Wrap(context.Canceled, "query", trans.Status(trans.Unavailable)), codes.Unavailable, 503},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := status.Convert(Public(tc.err))
			if st.Code() != tc.code || len(st.Details()) != 0 {
				t.Fatalf("status = %v", st)
			}
			if p, err := HTTPProblem(tc.err); err != nil || p.Status != tc.http || len(p.Details) != 0 {
				t.Fatalf("HTTPProblem = %+v, %v", p, err)
			}
		})
	}
}
