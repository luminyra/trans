package mw

import (
	"context"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// Keep this field number in sync with trans/proto/trans/v1/access.proto.
// The proto module's access compatibility test checks the extension number.
// rpc reads the option from the wire instead of importing its generated
// package: the proto module requires rest, which requires rpc, so the import
// would make the modules require each other.
const accessField = 55283

type access struct {
	declared bool
	public   bool
	scopes   []string
}

var accessRules sync.Map // full method name to func() access

func accessOf(fullMethod string) access {
	if cached, ok := accessRules.Load(fullMethod); ok {
		return cached.(func() access)()
	}
	resolve, _ := accessRules.LoadOrStore(fullMethod, sync.OnceValue(func() access {
		return resolveAccess(fullMethod)
	}))
	return resolve.(func() access)()
}

func resolveAccess(fullMethod string) access {
	path, ok := strings.CutPrefix(fullMethod, "/")
	service, method, split := strings.Cut(path, "/")
	if !ok || !split || !protoreflect.Name(method).IsValid() {
		return access{}
	}
	if healthMethod(fullMethod) {
		return access{declared: true, public: true}
	}
	descriptor, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(service))
	svc, isService := descriptor.(protoreflect.ServiceDescriptor)
	if err != nil || !isService {
		return access{}
	}
	m := svc.Methods().ByName(protoreflect.Name(method))
	if m == nil {
		return access{}
	}
	// Marshaling includes the extension whether it is linked or kept unknown.
	raw, err := proto.Marshal(m.Options())
	if err != nil {
		return access{}
	}
	return parseAccess(raw)
}

func parseAccess(raw []byte) access {
	var rule access
	for len(raw) != 0 {
		number, kind, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return access{}
		}
		raw = raw[n:]
		if number == accessField && kind == protowire.BytesType {
			var message []byte
			message, n = protowire.ConsumeBytes(raw)
			if n < 0 || !rule.merge(message) {
				return access{}
			}
			rule.declared = true
		} else {
			n = protowire.ConsumeFieldValue(number, kind, raw)
			if n < 0 {
				return access{}
			}
		}
		raw = raw[n:]
	}
	return rule
}

func (a *access) merge(raw []byte) bool {
	for len(raw) != 0 {
		number, kind, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return false
		}
		raw = raw[n:]
		switch {
		case number == 1 && kind == protowire.VarintType:
			value, length := protowire.ConsumeVarint(raw)
			n = length
			a.public = value != 0
		case number == 2 && kind == protowire.BytesType:
			scope, length := protowire.ConsumeString(raw)
			n = length
			if !utf8.ValidString(scope) {
				return false
			}
			a.scopes = append(a.scopes, scope)
		default:
			n = protowire.ConsumeFieldValue(number, kind, raw)
		}
		if n < 0 {
			return false
		}
		raw = raw[n:]
	}
	return true
}

// Authorize enforces the (trans.v1.access) option declared on each method.
// Install it after Authenticate or Identify. Public methods pass. For every
// other declared method, check runs with the declared scopes, none for an
// empty declaration, and must return nil: it must also fail for an
// anonymous caller, which Identify lets through. Undeclared methods return
// PermissionDenied. Pass seal.RequireScopes as check. A nil check panics.
// An error from check maps to a status as in [Authenticate].
func Authorize(check func(ctx context.Context, scopes ...string) error) Server {
	if check == nil {
		panic("mw: Authorize requires a scope check")
	}
	return wrapServer(func(ctx context.Context, method string, _ bool, next func(context.Context) error) error {
		rule := accessOf(method)
		if !rule.declared {
			return status.Errorf(codes.PermissionDenied, "no access rule for %s", method)
		}
		if !rule.public {
			if err := check(ctx, slices.Clone(rule.scopes)...); err != nil {
				return authenticationFailure(ctx, err)
			}
		}
		return next(ctx)
	})
}
