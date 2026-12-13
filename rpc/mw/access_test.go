package mw_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

var accessFixtureID atomic.Uint64

// registerAccessFixture constructs a service without importing the extension.
func registerAccessFixture(t *testing.T, methods map[string]*descriptorpb.MethodOptions) string {
	t.Helper()
	name := fmt.Sprintf("mwaccessfixture%d", accessFixtureID.Add(1))
	service := &descriptorpb.ServiceDescriptorProto{Name: proto.String("Service")}
	for method, opts := range methods {
		service.Method = append(service.Method, &descriptorpb.MethodDescriptorProto{
			Name: proto.String(method), Options: opts,
			InputType: proto.String(".google.protobuf.Empty"), OutputType: proto.String(".google.protobuf.Empty"),
		})
	}
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: proto.String(name + ".proto"), Package: proto.String(name), Syntax: proto.String("proto3"),
		Dependency: []string{emptypb.File_google_protobuf_empty_proto.Path()},
		Service:    []*descriptorpb.ServiceDescriptorProto{service},
	}, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	if err := protoregistry.GlobalFiles.RegisterFile(file); err != nil {
		t.Fatal(err)
	}
	return name + ".Service"
}

func accessOption(messages ...[]byte) *descriptorpb.MethodOptions {
	options := &descriptorpb.MethodOptions{}
	var wire []byte
	for _, message := range messages {
		wire = protowire.AppendTag(wire, 55283, protowire.BytesType)
		wire = protowire.AppendBytes(wire, message)
	}
	options.ProtoReflect().SetUnknown(wire)
	return options
}

func accessMessage(public bool, scopes ...string) []byte {
	var value uint64
	if public {
		value = 1
	}
	wire := protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), value)
	for _, scope := range scopes {
		wire = protowire.AppendString(protowire.AppendTag(wire, 2, protowire.BytesType), scope)
	}
	return wire
}

func TestMethodAccess(t *testing.T) {
	service := registerAccessFixture(t, map[string]*descriptorpb.MethodOptions{
		"Undeclared": nil,
		"Public":     accessOption(accessMessage(true, "ignored")),
		"Private":    accessOption(nil),
		"Scope":      accessOption(accessMessage(false, "orders.read", "orders.write")),
		"Merged":     accessOption(accessMessage(true, "first"), accessMessage(false, "second")),
		"LastPublic": accessOption(accessMessage(false, "first"), accessMessage(true, "second")),
		"Malformed":  accessOption(accessMessage(true), []byte{0x12, 0x05}),
	})
	type verifiedKey struct{}
	const authHeader = "Bearer test-inbound-credential"
	for _, tc := range []struct {
		name, method string
		anonymous    bool
		scopes       []string
		checkError   error
		code         codes.Code
		authCalls    int
	}{
		{name: "public", method: "Public", anonymous: true},
		{name: "empty authenticated", method: "Private", authCalls: 1},
		{name: "empty anonymous", method: "Private", anonymous: true, code: codes.Unauthenticated, authCalls: 1},
		{name: "all scopes", method: "Scope", scopes: []string{"orders.read", "orders.write"}, authCalls: 1},
		{name: "forbidden", method: "Scope", scopes: []string{"orders.read", "orders.write"},
			checkError: errs.New("private reason", errs.Code.Attr("SEAL_FORBIDDEN")), code: codes.PermissionDenied, authCalls: 1},
		{name: "other scope failure", method: "Scope", scopes: []string{"orders.read", "orders.write"},
			checkError: errors.New("private reason"), code: codes.Unauthenticated, authCalls: 1},
		{name: "merged scopes and last private", method: "Merged", scopes: []string{"first", "second"}, authCalls: 1},
		{name: "last public", method: "LastPublic", anonymous: true},
		{name: "undeclared", method: "Undeclared", code: codes.PermissionDenied, authCalls: 1},
		{name: "unknown method", method: "Missing", code: codes.PermissionDenied, authCalls: 1},
		{name: "unknown service", method: "/missing.Service/Method", code: codes.PermissionDenied, authCalls: 1},
		{name: "malformed method", method: "invalid/extra/path", code: codes.PermissionDenied, authCalls: 1},
		{name: "malformed option", method: "Malformed", code: codes.PermissionDenied, authCalls: 1},
		{name: "health check", method: "/grpc.health.v1.Health/Check", anonymous: true},
		{name: "health watch", method: "/grpc.health.v1.Health/Watch", anonymous: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, stream := range []bool{false, true} {
				ctx := t.Context()
				if !tc.anonymous {
					ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", authHeader))
				}
				fullMethod := tc.method
				if fullMethod != "" && fullMethod[0] != '/' && tc.name != "malformed method" {
					fullMethod = "/" + service + "/" + fullMethod
				}
				authCalls, scopeCalls, handlerCalls := 0, 0, 0
				auth := mw.Authenticate(func(ctx context.Context, header string) (context.Context, error) {
					authCalls++
					if header != authHeader {
						return nil, errors.New("private reason")
					}
					return context.WithValue(ctx, verifiedKey{}, true), nil
				})
				authorize := mw.Authorize(func(ctx context.Context, scopes ...string) error {
					scopeCalls++
					if ctx.Value(verifiedKey{}) != true || !slices.Equal(scopes, tc.scopes) {
						t.Error("scope checker received the wrong identity or declaration")
					}
					if len(scopes) > 0 {
						scopes[0] = "changed"
					}
					return tc.checkError
				})
				err := serverCall(auth, stream, ctx, fullMethod, func(ctx context.Context) error {
					return serverCall(authorize, stream, ctx, fullMethod, func(context.Context) error {
						handlerCalls++
						return nil
					})
				})
				wantScopes, wantHandler := 0, 0
				if len(tc.scopes) > 0 || tc.name == "empty authenticated" {
					wantScopes = 1
				}
				if tc.code == codes.OK {
					wantHandler = 1
				}
				if status.Code(err) != tc.code || authCalls != tc.authCalls || scopeCalls != wantScopes || handlerCalls != wantHandler {
					t.Fatalf("stream=%t status=%s auth=%d scopes=%d handler=%d", stream, status.Code(err), authCalls, scopeCalls, handlerCalls)
				}
				if tc.code == codes.PermissionDenied && tc.checkError == nil &&
					status.Convert(err).Message() != "no access rule for "+fullMethod {
					t.Fatal("undeclared method did not identify the missing rule")
				}
			}
		})
	}
}

// Identify admits anonymous callers, so Authorize must stop them at methods
// that are not public.
func TestAuthorizeAfterIdentify(t *testing.T) {
	service := registerAccessFixture(t, map[string]*descriptorpb.MethodOptions{
		"Public":  accessOption(accessMessage(true)),
		"Private": accessOption(nil),
	})
	type verifiedKey struct{}
	identify := mw.Identify(func(ctx context.Context, header string) (context.Context, error) {
		if header == "" {
			return ctx, nil
		}
		return context.WithValue(ctx, verifiedKey{}, true), nil
	})
	authorize := mw.Authorize(func(ctx context.Context, scopes ...string) error {
		if ctx.Value(verifiedKey{}) != true {
			return errors.New("anonymous")
		}
		return nil
	})
	for _, tc := range []struct {
		method, header string
		code           codes.Code
	}{
		{"Public", "", codes.OK},
		{"Private", "", codes.Unauthenticated},
		{"Private", "Bearer token", codes.OK},
	} {
		ctx := t.Context()
		if tc.header != "" {
			ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", tc.header))
		}
		method := "/" + service + "/" + tc.method
		err := serverCall(identify, false, ctx, method, func(ctx context.Context) error {
			return serverCall(authorize, false, ctx, method, func(context.Context) error { return nil })
		})
		if status.Code(err) != tc.code {
			t.Errorf("%s with %q: %s, want %s", tc.method, tc.header, status.Code(err), tc.code)
		}
	}
}

func TestAuthorizeRequiresCheck(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("Authorize accepted a nil check")
		}
	}()
	_ = mw.Authorize(nil)
}
