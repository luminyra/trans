package mw

import (
	"context"
	"crypto/tls"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// ServiceAuthorizationKey is the metadata key of a service token, which
// tells the calling service apart from the user in authorization.
const ServiceAuthorizationKey = "service-authorization"

// Workload passes fn the TLS state that the server verified for the
// connection, nil without TLS, and the service-authorization metadata value,
// "" without one, on every method, so that fn can learn the calling
// service, and continues with the context fn returns. Pass the Authenticate
// method of a github.com/luminyra/seal/workload Identity. More than one
// value fails with Unauthenticated before fn runs; an error from fn maps to
// a status as with [Authenticate].
func Workload(fn func(context.Context, *tls.ConnectionState, string) (context.Context, error)) Server {
	return wrapServer(func(ctx context.Context, _ string, _ bool, next func(context.Context) error) error {
		values := metadata.ValueFromIncomingContext(ctx, ServiceAuthorizationKey)
		if len(values) > 1 {
			return status.Error(codes.Unauthenticated, "unauthenticated")
		}
		var token string
		if len(values) == 1 {
			token = values[0]
		}
		var state *tls.ConnectionState
		if p, ok := peer.FromContext(ctx); ok {
			if info, ok := p.AuthInfo.(credentials.TLSInfo); ok {
				state = &info.State
			}
		}
		identified, err := fn(ctx, state, token)
		if err != nil {
			return authenticationFailure(ctx, err)
		}
		return next(identified)
	})
}
