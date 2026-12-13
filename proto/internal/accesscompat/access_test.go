package accesscompat

import (
	"context"
	"slices"
	"testing"

	fixture "github.com/luminyra/trans/proto/testdata/v1"
	transv1 "github.com/luminyra/trans/proto/trans/v1"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

func TestAccessExtensionCompatibility(t *testing.T) {
	if transv1.E_Access.Field != 55283 || transv1.E_Access.TypeDescriptor().Number() != 55283 {
		t.Fatal("access extension does not use the RPC reader's field number")
	}
	service := fixture.File_testdata_v1_access_fixture_proto.Services().ByName("AccessFixtureService")
	for _, tc := range []struct {
		method protoreflect.Name
		access *transv1.Access
		code   codes.Code
	}{
		{"Open", &transv1.Access{Public: true, Scopes: []string{"ignored"}}, codes.OK},
		{"Authenticated", &transv1.Access{}, codes.OK},
		{"Restricted", &transv1.Access{Scopes: []string{"orders.read", "orders.write"}}, codes.OK},
		{"Undeclared", nil, codes.PermissionDenied},
	} {
		t.Run(string(tc.method), func(t *testing.T) {
			descriptor := service.Methods().ByName(tc.method)
			options, _ := descriptor.Options().(*descriptorpb.MethodOptions)
			if proto.HasExtension(options, transv1.E_Access) != (tc.access != nil) {
				t.Fatal("generated method does not have the declared extension")
			}
			if tc.access != nil && !proto.Equal(proto.GetExtension(options, transv1.E_Access).(*transv1.Access), tc.access) {
				t.Fatal("generated method does not have the declared access policy")
			}
			var wantScopes []string
			if !tc.access.GetPublic() {
				wantScopes = tc.access.GetScopes()
			}
			checks, handlers := 0, 0
			auth := mw.Authorize(func(_ context.Context, scopes ...string) error {
				checks++
				if !slices.Equal(scopes, wantScopes) {
					t.Error("RPC did not read the scopes from the linked extension")
				}
				return nil
			})
			fullMethod := "/" + string(service.FullName()) + "/" + string(tc.method)
			_, err := auth.Unary(t.Context(), nil, &grpc.UnaryServerInfo{FullMethod: fullMethod}, func(context.Context, any) (any, error) {
				handlers++
				return nil, nil
			})
			// Every declared method that is not public is checked, with or
			// without scopes; an undeclared one is denied unchecked.
			wantChecks, wantHandlers := 0, 0
			if tc.access != nil && !tc.access.GetPublic() {
				wantChecks = 1
			}
			if tc.code == codes.OK {
				wantHandlers = 1
			}
			if status.Code(err) != tc.code || checks != wantChecks || handlers != wantHandlers {
				t.Fatalf("status=%s scopes=%d handler=%d", status.Code(err), checks, handlers)
			}
		})
	}
}
