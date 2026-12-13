package mw_test

import (
	"context"
	"errors"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/seal"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

func dialIdentityService(t *testing.T, service string, verifier *seal.Verifier, run func(context.Context) error, options ...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	unary, streams := mw.ServerChain(mw.Authenticate(verifier.Authenticate), mw.Authorize(seal.RequireScopes))
	opts := rpc.Options{UnaryInterceptors: unary, StreamInterceptors: streams}
	srv := grpc.NewServer(opts.ServerOptions()...)
	listener := bufconn.Listen(64 << 10)
	t.Cleanup(func() {
		srv.Stop()
		_ = listener.Close()
	})
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: service,
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Lookup",
			Handler: func(impl any, ctx context.Context, decode func(any) error, intercept grpc.UnaryServerInterceptor) (any, error) {
				in := new(emptypb.Empty)
				if err := decode(in); err != nil {
					return nil, err
				}
				return intercept(ctx, in, &grpc.UnaryServerInfo{Server: impl, FullMethod: "/" + service + "/Lookup"},
					func(ctx context.Context, _ any) (any, error) { return &emptypb.Empty{}, run(ctx) })
			},
		}},
	}, struct{}{})
	go func() { _ = srv.Serve(listener) }()
	options = append(options, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return listener.DialContext(ctx)
	}), grpc.WithTransportCredentials(insecure.NewCredentials()))
	conn, err := grpc.NewClient("passthrough:///"+service, options...)
	if err != nil {
		t.Fatal("could not open test service connection")
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestIdentityAcrossServices(t *testing.T) {
	const issuer = "https://identity.example"
	const scope = "orders.read"
	now := time.Now
	key, err := seal.GenerateKey("EdDSA")
	if err != nil {
		t.Fatal("could not generate a test signing key")
	}
	ring, err := seal.NewKeyRing(key)
	if err != nil {
		t.Fatal("could not initialize a test key ring")
	}
	signer, err := seal.NewSigner(seal.SignerConfig{Issuer: issuer, Keys: ring, Now: now})
	if err != nil {
		t.Fatal("could not create a signer")
	}
	audience := []string{"orders", "data"}
	issue := func(subject, tenant string, scopes ...string) string {
		t.Helper()
		signed, err := signer.Sign(t.Context(), seal.Token{
			Subject: subject, Tenant: tenant, Audience: audience, Scopes: scopes,
		})
		if err != nil {
			t.Fatal("could not sign a test credential")
		}
		return signed
	}
	newVerifier := func(audience string) *seal.Verifier {
		t.Helper()
		v, err := seal.NewVerifier(seal.VerifierConfig{Issuer: issuer, Audience: []string{audience}, Keys: ring, Now: now})
		if err != nil {
			t.Fatal("could not create a verifier")
		}
		return v
	}
	user := issue("customer", "store", scope)
	service := issue("orders-job", "", scope)
	denied := issue("customer", "store", "orders.write")
	rule := map[string]*descriptorpb.MethodOptions{"Lookup": accessOption(accessMessage(false, scope))}
	serviceA, serviceB := registerAccessFixture(t, rule), registerAccessFixture(t, rule)
	type identity struct {
		subject, tenant string
		forwardsUser    bool
		forwardsJob     bool
	}
	observed := make(chan identity, 3)
	fallback := tokenSource(func(context.Context) (string, error) { return service, nil })
	unary, stream := mw.ClientChain(mw.Bearer(seal.Forward(fallback)))
	b := dialIdentityService(t, serviceB, newVerifier("data"), func(ctx context.Context) error {
		c, ok := seal.FromContext(ctx)
		if !ok {
			return status.Error(codes.Internal, "downstream identity missing")
		}
		auth := metadata.ValueFromIncomingContext(ctx, "authorization")
		observed <- identity{
			subject: c.Subject, tenant: c.Tenant,
			forwardsUser: slices.Equal(auth, []string{"Bearer " + user}),
			forwardsJob:  slices.Equal(auth, []string{"Bearer " + service}),
		}
		return nil
	}, grpc.WithChainUnaryInterceptor(unary...), grpc.WithChainStreamInterceptor(stream...))
	invoke := func(ctx context.Context, connection *grpc.ClientConn, service string) error {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return connection.Invoke(ctx, "/"+service+"/Lookup", &emptypb.Empty{}, &emptypb.Empty{})
	}
	callDownstream := func(ctx context.Context) error { return invoke(ctx, b, serviceB) }
	a := dialIdentityService(t, serviceA, newVerifier("orders"), callDownstream)

	wantIdentity := func(want identity) {
		t.Helper()
		select {
		case received := <-observed:
			if received != want {
				t.Fatal("downstream received the wrong credential or verified claims")
			}
		default:
			t.Fatal("downstream did not receive the call")
		}
	}
	if err := invoke(metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+user), a, serviceA); err != nil {
		t.Fatalf("user request failed with status %s", status.Code(err))
	}
	wantIdentity(identity{subject: "customer", tenant: "store", forwardsUser: true})

	if err := callDownstream(t.Context()); err != nil {
		t.Fatalf("scheduled task failed with status %s", status.Code(err))
	}
	wantIdentity(identity{subject: "orders-job", forwardsJob: true})

	if err := invoke(metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer "+denied), a, serviceA); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("insufficient scope returned %s", status.Code(err))
	}
	select {
	case <-observed:
		t.Fatal("scope failure reached the downstream service")
	default:
	}
}

type failingKeys struct{}

func (failingKeys) Key(context.Context, string, string) (any, error) {
	return nil, errors.New("dial tcp 10.0.0.9:443: connection refused")
}

// When the verifier cannot reach its keys, the caller may retry: the call
// fails with Unavailable instead of Unauthenticated.
func TestAuthenticateKeysUnavailable(t *testing.T) {
	key, err := seal.GenerateKey("EdDSA")
	if err != nil {
		t.Fatal(err)
	}
	ring, err := seal.NewKeyRing(key)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := seal.NewSigner(seal.SignerConfig{Issuer: "https://identity.example", Keys: ring})
	if err != nil {
		t.Fatal(err)
	}
	token, err := signer.Sign(t.Context(), seal.Token{Subject: "customer", Audience: []string{"orders"}})
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := seal.NewVerifier(seal.VerifierConfig{Issuer: "https://identity.example", Audience: []string{"orders"}, Keys: failingKeys{}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "Bearer "+token))
	err = serverCall(mw.Authenticate(verifier.Authenticate), false, ctx, method, func(context.Context) error { return nil })
	if st := status.Convert(err); st.Code() != codes.Unavailable || !errors.Is(err, seal.ErrKeysUnavailable) || strings.Contains(st.Message(), "10.0.0.9") {
		t.Fatalf("error = %v, status %v", err, st)
	}
}
