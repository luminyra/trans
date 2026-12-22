package rpc

import (
	"context"
	"crypto/tls"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const authorizationKey = "authorization"

// DialTLS is [Dial] for a client that sends secrets, such as a service's SDK:
// a nil opts.TLS selects TLS 1.2 or later with the system's certificate
// authorities instead of plaintext. Only plaintext, for a private network,
// connects without TLS, whatever opts.TLS says.
func DialTLS(target string, plaintext bool, opts ClientOptions) (*grpc.ClientConn, error) {
	if plaintext {
		opts.TLS = nil
	} else if opts.TLS == nil {
		opts.TLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	return Dial(target, opts)
}

// WithBearer makes the calls of the context with token as their bearer
// authorization, such as a user's access token to call as that user. It
// replaces an authorization the context already carries, such as an earlier
// WithBearer: mw.Authenticate rejects a call with more than one.
func WithBearer(ctx context.Context, token string) context.Context {
	md, _ := metadata.FromOutgoingContext(ctx) // a copy
	if md == nil {
		md = metadata.MD{}
	}
	md.Set(authorizationKey, "Bearer "+token)
	return metadata.NewOutgoingContext(ctx, md)
}

// WithKey returns a connection that sends key as the bearer authorization of
// every call over cc, in place of one that the call's context carries. Use it
// for a service that a backend calls as itself alone, where a user's token
// from [WithBearer] must not decide whom the call acts for.
func WithKey(cc grpc.ClientConnInterface, key string) grpc.ClientConnInterface {
	return WithContext(cc, func(ctx context.Context) (context.Context, error) {
		return WithBearer(ctx, key), nil
	})
}

// WithDefaultKey is [WithKey] for a service that also takes users' tokens: a
// call whose context carries an authorization, as from [WithBearer], keeps it,
// even an empty token, so that a call meant for a user never gets the rights
// of the key.
func WithDefaultKey(cc grpc.ClientConnInterface, key string) grpc.ClientConnInterface {
	authorization := "Bearer " + key
	return WithContext(cc, func(ctx context.Context) (context.Context, error) {
		if md, _ := metadata.FromOutgoingContext(ctx); len(md.Get(authorizationKey)) == 0 {
			ctx = metadata.AppendToOutgoingContext(ctx, authorizationKey, authorization)
		}
		return ctx, nil
	})
}

// WithContext returns a connection that makes each call over cc with the
// context that prepare returns for the call's own, such as one with a signed
// identity in its metadata. A call for which prepare fails is not made and
// returns the error as it is. Unlike an interceptor, it applies to the
// clients made from the returned connection alone, so that several clients
// can share cc with different credentials.
func WithContext(cc grpc.ClientConnInterface, prepare func(context.Context) (context.Context, error)) grpc.ClientConnInterface {
	return preparedConn{cc, prepare}
}

type preparedConn struct {
	cc      grpc.ClientConnInterface
	prepare func(context.Context) (context.Context, error)
}

func (c preparedConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	ctx, err := c.prepare(ctx)
	if err != nil {
		return err
	}
	return c.cc.Invoke(ctx, method, args, reply, opts...)
}

func (c preparedConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	ctx, err := c.prepare(ctx)
	if err != nil {
		return nil, err
	}
	return c.cc.NewStream(ctx, desc, method, opts...)
}
