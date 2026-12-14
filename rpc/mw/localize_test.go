package mw_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"github.com/luminyra/veto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// dictionary is a Translator for "zh" with {name} parameters.
type dictionary map[string]string

func (d dictionary) Translate(language, key string, params map[string]any) (string, bool) {
	text, ok := d[key]
	if !ok || !strings.HasPrefix(language, "zh") {
		return "", false
	}
	for name, v := range params {
		text = strings.ReplaceAll(text, "{"+name+"}", fmt.Sprint(v))
	}
	return text, !strings.Contains(text, "{")
}

var zh = dictionary{
	"shop.example.com/ORDER_NOT_FOUND": "没有订单 {id}",
	"veto/REQUIRED":                    "为必填项",
	"veto/TOO_SHORT":                   "至少 {count} 个字符",
	"trans/INTERNAL":                   "服务器错误",
	"trans/UNAUTHENTICATED":            "请登录",
	"trans/NOT_FOUND":                  "不存在",
}

const shop trans.Domain = "shop.example.com"

var errNoOrder = shop.Error(trans.NotFound, "ORDER_NOT_FOUND", "Order not found.")

type localizedRequest struct{ wrapperspb.StringValue }

func (r *localizedRequest) Validate() error {
	return veto.Field("name", r.GetValue(), veto.Required, veto.MinRunes(3))
}

func fail(name string) error {
	switch name {
	case "domain":
		return errs.Wrap(errNoOrder, "load", trans.Params("id", 7))
	case "native":
		return status.Error(codes.NotFound, "Not Found")
	case "custom":
		return status.Error(codes.NotFound, "job 7 is gone")
	case "reason":
		st, _ := status.New(codes.NotFound, "x").WithDetails(&errdetails.ErrorInfo{Domain: "shop.example.com", Reason: "UNKNOWN_ONE"})
		return st.Err()
	case "handler-localized":
		return trans.LocalizeError(zh, "zh", veto.Field("name", "", veto.Required))
	}
	return errors.New("secret")
}

var description = grpc.ServiceDesc{
	ServiceName: "test.Localized",
	HandlerType: (*any)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Call",
		Handler: func(srv any, ctx context.Context, decode func(any) error, intercept grpc.UnaryServerInterceptor) (any, error) {
			req := new(localizedRequest)
			if err := decode(req); err != nil {
				return nil, err
			}
			return intercept(ctx, req, &grpc.UnaryServerInfo{FullMethod: "/test.Localized/Call"}, func(context.Context, any) (any, error) {
				return nil, fail(req.GetValue())
			})
		},
	}},
	Streams: []grpc.StreamDesc{{
		StreamName: "Watch", ServerStreams: true, ClientStreams: true,
		Handler: func(_ any, stream grpc.ServerStream) error {
			req := new(localizedRequest)
			if err := stream.RecvMsg(req); err != nil {
				return err
			}
			return fail(req.GetValue())
		},
	}},
}

func TestLocalize(t *testing.T) {
	var seen []error
	unary, stream := mw.ServerChain(mw.Server{
		Unary: func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			resp, err := next(ctx, req)
			seen = append(seen, err)
			return resp, err
		},
	}, mw.Localize(zh), mw.Authenticate(func(ctx context.Context, token string) (context.Context, error) {
		if token == "bad" {
			return nil, errors.New("expired")
		}
		return ctx, nil
	}))
	opts := rpc.Options{UnaryInterceptors: unary, StreamInterceptors: stream}
	server := grpc.NewServer(opts.ServerOptions()...)
	server.RegisterService(&description, struct{}{})
	listener := bufconn.Listen(1 << 16)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///bufconn", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	call := func(name, language, token string, streaming bool) (*status.Status, metadata.MD) {
		ctx := t.Context()
		if language != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "accept-language", language)
		}
		if token != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, "authorization", token)
		}
		var trailer metadata.MD
		if !streaming {
			err := conn.Invoke(ctx, "/test.Localized/Call", wrapperspb.String(name), new(wrapperspb.StringValue), grpc.Trailer(&trailer))
			return status.Convert(err), trailer
		}
		s, err := conn.NewStream(ctx, &description.Streams[0], "/test.Localized/Watch")
		if err != nil {
			t.Fatal(err)
		}
		if err := s.SendMsg(wrapperspb.String(name)); err != nil {
			t.Fatal(err)
		}
		err = s.RecvMsg(new(wrapperspb.StringValue))
		return status.Convert(err), s.Trailer()
	}

	for _, tc := range []struct {
		name, request, token string
		code                 codes.Code
		message              string
		violation            string
	}{
		{"required", "", "", codes.InvalidArgument, "name 为必填项", "为必填项"},
		{"params", "ab", "", codes.InvalidArgument, "name 至少 3 个字符", "至少 3 个字符"},
		{"domain", "domain", "", codes.NotFound, "没有订单 7", ""},
		{"internal", "internal", "", codes.Internal, "服务器错误", ""},
		{"native status", "native", "", codes.NotFound, "不存在", ""},
		{"authentication", "native", "bad", codes.Unauthenticated, "请登录", ""},
		{"handler localized", "handler-localized", "", codes.InvalidArgument, "name 为必填项", "为必填项"},
	} {
		for _, streaming := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s stream=%t", tc.name, streaming), func(t *testing.T) {
				st, trailer := call(tc.request, "zh-CN", tc.token, streaming)
				if st.Code() != tc.code || st.Message() != tc.message {
					t.Fatalf("%s %q", st.Code(), st.Message())
				}
				if len(trailer.Get(rpc.LocalizedKey)) == 0 {
					t.Errorf("trailer %v", trailer)
				}
				var got string
				for _, detail := range st.Details() {
					if bad, ok := detail.(*errdetails.BadRequest); ok {
						v := bad.GetFieldViolations()[0]
						got = v.GetDescription()
						if v.GetField() != "name" || v.GetReason() == "" {
							t.Error("lost field or reason", v)
						}
					}
				}
				if got != tc.violation {
					t.Errorf("violation %q", got)
				}
			})
		}
	}
	for _, streaming := range []bool{false, true} {
		for _, tc := range []struct{ request, language, message string }{
			{"", "en", "name is required"},
			{"", "", "name is required"},
			{"custom", "zh", "job 7 is gone"},
			{"reason", "zh", "x"},
		} {
			st, trailer := call(tc.request, tc.language, "", streaming)
			if st.Message() != tc.message || len(trailer.Get(rpc.LocalizedKey)) != 0 {
				t.Errorf("%q %q: %q %v", tc.request, tc.language, st.Message(), trailer)
			}
		}
	}
	// Outer interceptors still find the original error.
	var found bool
	for _, err := range seen {
		found = found || errors.Is(err, errNoOrder) && strings.Contains(err.Error(), "load")
	}
	if !found {
		t.Error("the original error was lost", seen)
	}
}

func TestLocalizeNil(t *testing.T) {
	if s := mw.Localize(nil); s.Unary != nil || s.Stream != nil {
		t.Error("middleware without a translator")
	}
	err := errors.New("x")
	if rpc.LocalizeError(nil, "zh", err) != err || rpc.LocalizeError(zh, "zh", nil) != nil {
		t.Error("changed")
	}
	// An error that rpc.Public reports as success stays.
	ok := status.FromContextError(nil).Err()
	if rpc.LocalizeError(zh, "zh", ok) != ok {
		t.Error("changed a success")
	}
}
