package rest

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/veto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"
)

type validationSignup struct {
	Name  string `json:"name"`
	Email string `json:"email"`
}

func (s *validationSignup) Validate() error {
	return veto.All(veto.Field("name", s.Name, veto.Required), veto.Field("email", s.Email, veto.Email))
}

// The synthetic service reuses a protobuf Struct on the wire and validates it
// in the same place as a Validate method on a generated request.
type signupMessage struct{ structpb.Struct }

func (s *signupMessage) Validate() error {
	req := validationSignup{
		Name:  s.Fields["name"].GetStringValue(),
		Email: s.Fields["email"].GetStringValue(),
	}
	return req.Validate()
}

const signupUnary = "/validation.Signups/Create"
const signupStream = "/validation.Signups/Import"

type signupService struct{ accepted atomic.Int32 }

var signupDesc = grpc.ServiceDesc{
	ServiceName: "validation.Signups",
	HandlerType: (*any)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Create",
		Handler: func(srv any, ctx context.Context, decode func(any) error, intercept grpc.UnaryServerInterceptor) (any, error) {
			msg := new(signupMessage)
			if err := decode(msg); err != nil {
				return nil, err
			}
			return intercept(ctx, msg, &grpc.UnaryServerInfo{Server: srv, FullMethod: signupUnary}, func(context.Context, any) (any, error) {
				srv.(*signupService).accepted.Add(1)
				return new(emptypb.Empty), nil
			})
		},
	}},
	Streams: []grpc.StreamDesc{{
		StreamName:    "Import",
		ClientStreams: true,
		Handler: func(srv any, stream grpc.ServerStream) error {
			for {
				err := stream.RecvMsg(new(signupMessage))
				if errors.Is(err, io.EOF) {
					return stream.SendMsg(new(emptypb.Empty))
				}
				if err != nil {
					return err
				}
				srv.(*signupService).accepted.Add(1)
			}
		},
	}},
}

func TestValidationAcrossTransports(t *testing.T) {
	const (
		invalid = `{"name":"","email":"ada@"}`
		valid   = `{"name":"Ada","email":"ada@example.com"}`
		detail  = "name is required; email must be an email address"
	)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	endpoint := rpc.NewEndpoint("127.0.0.1:0", rpc.Options{})
	t.Cleanup(func() { _ = endpoint.Close() })
	gateway := Mount(endpoint, Options{})
	service := new(signupService)

	invoke := func(conn grpc.ClientConnInterface, ctx context.Context, req *structpb.Struct, opts ...grpc.CallOption) (*emptypb.Empty, error) {
		out := new(emptypb.Empty)
		return out, conn.Invoke(ctx, signupUnary, req, out, opts...)
	}
	open := func(conn grpc.ClientConnInterface, ctx context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[structpb.Struct, emptypb.Empty], error) {
		stream, err := conn.NewStream(ctx, &signupDesc.Streams[0], signupStream, opts...)
		if err != nil {
			return nil, err
		}
		return &grpc.GenericClientStream[structpb.Struct, emptypb.Empty]{ClientStream: stream}, nil
	}
	if err := gateway.Register(Service{
		Name:    signupDesc.ServiceName,
		Install: func(s grpc.ServiceRegistrar) { s.RegisterService(&signupDesc, service) },
		Bindings: []Binding{
			Unary("POST /create", func(ctx context.Context, req *structpb.Struct, opts ...grpc.CallOption) (*emptypb.Empty, error) {
				return invoke(gateway.Conn(), ctx, req, opts...)
			}, Body("*")),
			ClientStream("POST /import", func(ctx context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[structpb.Struct, emptypb.Empty], error) {
				return open(gateway.Conn(), ctx, opts...)
			}, Body("*")),
		},
	}); err != nil {
		t.Fatal(err)
	}

	plain := trans.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		var req validationSignup
		return trans.ReadJSON(r, &req)
	})
	problem := func(w *httptest.ResponseRecorder) any {
		t.Helper()
		var p struct {
			Status  int              `json:"status"`
			Code    string           `json:"code"`
			Detail  string           `json:"detail"`
			Details []jsontext.Value `json:"details"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil || w.Code != 400 || p.Status != 400 ||
			p.Code != "INVALID_ARGUMENT" || p.Detail != detail || len(p.Details) != 1 ||
			w.Header().Get("Content-Type") != "application/problem+json" {
			t.Fatalf("response = %d %s, decode error = %v", w.Code, w.Body, err)
		}
		var result any
		if err := json.Unmarshal(p.Details[0], &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	want := problem(serve(plain, request("POST", "/", "application/json", invalid)))
	for _, w := range []*httptest.ResponseRecorder{
		serve(gateway, request("POST", "/create", "application/json", invalid)),
		serve(gateway, request("POST", "/import", "application/x-ndjson", valid+"\n"+invalid+"\n")),
	} {
		if got := problem(w); !reflect.DeepEqual(got, want) {
			t.Fatalf("gateway detail = %v, plain HTTP = %v", got, want)
		}
	}
	if got := service.accepted.Load(); got != 1 {
		t.Fatalf("accepted %d gateway messages, want only the first stream message", got)
	}

	if err := endpoint.Start(ctx); err != nil {
		t.Fatal(err)
	}
	conn, err := grpc.NewClient(endpoint.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	badReq := new(structpb.Struct)
	if err := protojson.Unmarshal([]byte(invalid), badReq); err != nil {
		t.Fatal(err)
	}
	_, err = invoke(conn, ctx, badReq)
	st := status.Convert(err)
	details := st.Details()
	if st.Code() != codes.InvalidArgument || st.Message() != detail || len(details) != 1 {
		t.Fatalf("native status = %v", st)
	}
	bad, ok := details[0].(*errdetails.BadRequest)
	if !ok || len(bad.FieldViolations) != 2 {
		t.Fatalf("native detail = %v", details[0])
	}
	message, err := anypb.New(bad)
	if err != nil {
		t.Fatal(err)
	}
	wire, err := protojson.Marshal(message)
	var got any
	if err != nil || json.Unmarshal(wire, &got) != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("native detail = %s, plain HTTP = %v", wire, want)
	}
	if !strings.Contains(string(wire), "google.rpc.BadRequest") || service.accepted.Load() != 1 {
		t.Fatal("native handler accepted invalid input")
	}
}
