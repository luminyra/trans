package mw_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/luminyra/seal"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// selfSigned returns a certificate for localhost that is its own authority.
func selfSigned(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost"}, DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true,
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool
}

type seen struct {
	state *tls.ConnectionState
	token string
}

func workloadServer(t *testing.T, creds credentials.TransportCredentials, fn func(context.Context, *tls.ConnectionState, string) (context.Context, error)) string {
	t.Helper()
	unary, streams := mw.ServerChain(mw.Workload(fn))
	opts := rpc.Options{UnaryInterceptors: unary, StreamInterceptors: streams}
	srv := grpc.NewServer(append(opts.ServerOptions(), grpc.Creds(creds))...)
	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.Workload", HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{MethodName: "Call", Handler: func(impl any, ctx context.Context, decode func(any) error, intercept grpc.UnaryServerInterceptor) (any, error) {
			in := new(emptypb.Empty)
			if err := decode(in); err != nil {
				return nil, err
			}
			return intercept(ctx, in, &grpc.UnaryServerInfo{Server: impl, FullMethod: "/test.Workload/Call"}, func(ctx context.Context, _ any) (any, error) {
				if ctx.Value(seen{}) == nil {
					return nil, status.Error(codes.FailedPrecondition, "no caller")
				}
				return &emptypb.Empty{}, nil
			})
		}}},
	}, struct{}{})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	return ln.Addr().String()
}

func TestWorkload(t *testing.T) {
	cert, pool := selfSigned(t)
	var got seen
	fn := func(ctx context.Context, state *tls.ConnectionState, token string) (context.Context, error) {
		got = seen{state, token}
		if token == "Bearer bad" {
			return ctx, seal.ErrUnauthenticated
		}
		if token == "Bearer other" {
			return ctx, seal.ErrForbidden
		}
		return context.WithValue(ctx, seen{}, true), nil
	}
	addr := workloadServer(t, credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{cert}, ClientCAs: pool, ClientAuth: tls.RequireAndVerifyClientCert,
	}), fn)
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		RootCAs: pool, ServerName: "localhost", Certificates: []tls.Certificate{cert},
	})))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	call := func(md ...string) error {
		ctx := metadata.AppendToOutgoingContext(t.Context(), md...)
		return conn.Invoke(ctx, "/test.Workload/Call", &emptypb.Empty{}, &emptypb.Empty{})
	}
	if err := call(mw.ServiceAuthorizationKey, "Bearer good"); err != nil {
		t.Fatal(err)
	}
	if got.token != "Bearer good" || got.state == nil || len(got.state.VerifiedChains) == 0 {
		t.Fatal("fn did not see the certificate and token")
	}
	for token, code := range map[string]codes.Code{"Bearer bad": codes.Unauthenticated, "Bearer other": codes.PermissionDenied} {
		if err := call(mw.ServiceAuthorizationKey, token); status.Code(err) != code {
			t.Fatal(token, err)
		}
	}
	if err := call(mw.ServiceAuthorizationKey, "a", mw.ServiceAuthorizationKey, "b"); status.Code(err) != codes.Unauthenticated {
		t.Fatal(err)
	}

	// Without TLS, fn sees no state.
	plain := workloadServer(t, insecure.NewCredentials(), fn)
	conn2, _ := grpc.NewClient(plain, grpc.WithTransportCredentials(insecure.NewCredentials()))
	defer conn2.Close()
	if err := conn2.Invoke(t.Context(), "/test.Workload/Call", &emptypb.Empty{}, &emptypb.Empty{}); err != nil || got.state != nil || got.token != "" {
		t.Fatal(err, got)
	}
}
