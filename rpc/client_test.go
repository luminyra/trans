package rpc

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http/httptest"
	"slices"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// recordingConn records the outgoing metadata of each call.
type recordingConn struct{ calls []metadata.MD }

func (c *recordingConn) record(ctx context.Context) {
	md, _ := metadata.FromOutgoingContext(ctx)
	c.calls = append(c.calls, md)
}

func (c *recordingConn) Invoke(ctx context.Context, _ string, _, _ any, _ ...grpc.CallOption) error {
	c.record(ctx)
	return nil
}

func (c *recordingConn) NewStream(ctx context.Context, _ *grpc.StreamDesc, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	c.record(ctx)
	return nil, nil
}

func TestClientAuthorization(t *testing.T) {
	background := metadata.AppendToOutgoingContext(context.Background(), "x-request-id", "r1")
	twice := metadata.AppendToOutgoingContext(background, "Authorization", "Bearer a", "authorization", "Bearer b")
	asUser := WithBearer(background, "user")
	contexts := map[string]context.Context{
		"none":         background,
		"user":         asUser,
		"another user": WithBearer(asUser, "other"),
		"replaced":     WithBearer(twice, "user"),
		"empty token":  WithBearer(background, ""),
	}
	for name, tc := range map[string]struct {
		wrap func(grpc.ClientConnInterface) grpc.ClientConnInterface
		want map[string]string
	}{
		"no key": {func(cc grpc.ClientConnInterface) grpc.ClientConnInterface { return cc },
			map[string]string{"none": "", "user": "Bearer user", "another user": "Bearer other", "replaced": "Bearer user", "empty token": "Bearer "}},
		"key alone": {func(cc grpc.ClientConnInterface) grpc.ClientConnInterface { return WithKey(cc, "key") },
			map[string]string{"none": "Bearer key", "user": "Bearer key", "another user": "Bearer key", "replaced": "Bearer key", "empty token": "Bearer key"}},
		"key or user": {func(cc grpc.ClientConnInterface) grpc.ClientConnInterface { return WithDefaultKey(cc, "key") },
			map[string]string{"none": "Bearer key", "user": "Bearer user", "another user": "Bearer other", "replaced": "Bearer user", "empty token": "Bearer "}},
	} {
		t.Run(name, func(t *testing.T) {
			for of, want := range tc.want {
				rec := &recordingConn{}
				health := healthpb.NewHealthClient(tc.wrap(rec))
				health.Check(contexts[of], nil)
				tc.wrap(rec).NewStream(contexts[of], nil, "/x/Y")
				for _, md := range []metadata.MD{rec.calls[0], rec.calls[1]} {
					var expected []string
					if want != "" {
						expected = []string{want}
					}
					if got := md.Get("authorization"); !slices.Equal(got, expected) {
						t.Errorf("%s: authorization = %q, want %q", of, got, expected)
					}
					if got := md.Get("x-request-id"); !slices.Equal(got, []string{"r1"}) {
						t.Errorf("%s: other metadata = %q", of, got)
					}
				}
			}
		})
	}
	if md, _ := metadata.FromOutgoingContext(asUser); !slices.Equal(md.Get("authorization"), []string{"Bearer user"}) {
		t.Errorf("a later call changed the context: %q", md)
	}
	if md, _ := metadata.FromOutgoingContext(WithBearer(context.Background(), "user")); !slices.Equal(md.Get("authorization"), []string{"Bearer user"}) {
		t.Errorf("WithBearer of a context without metadata = %q", md)
	}
}

func TestWithContextFails(t *testing.T) {
	refused := errors.New("no admin key")
	rec := &recordingConn{}
	cc := WithContext(rec, func(ctx context.Context) (context.Context, error) { return ctx, refused })
	if err := cc.Invoke(context.Background(), "/x/Y", nil, nil); err != refused {
		t.Errorf("Invoke = %v", err)
	}
	if _, err := cc.NewStream(context.Background(), nil, "/x/Y"); err != refused {
		t.Errorf("NewStream = %v", err)
	}
	if len(rec.calls) != 0 {
		t.Errorf("%d calls were made", len(rec.calls))
	}
}

func TestDialTLS(t *testing.T) {
	pair := httptest.NewUnstartedServer(nil)
	pair.StartTLS()
	defer pair.Close()
	roots := x509.NewCertPool()
	roots.AddCert(pair.Certificate())

	serve := func(opts ...grpc.ServerOption) string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		s := grpc.NewServer(opts...)
		healthpb.RegisterHealthServer(s, healthpb.UnimplementedHealthServer{})
		go s.Serve(l)
		t.Cleanup(s.Stop)
		return l.Addr().String()
	}
	secure := serve(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: pair.TLS.Certificates})))
	plain := serve()

	custom := &tls.Config{RootCAs: roots, ServerName: "example.com"}
	for name, tc := range map[string]struct {
		target    string
		plaintext bool
		tls       *tls.Config
		reached   bool
	}{
		"TLS by default":                       {plain, false, nil, false},
		"the default verifies the server":      {secure, false, nil, false},
		"own TLS configuration":                {secure, false, custom, true},
		"plaintext":                            {plain, true, nil, true},
		"plaintext over own TLS configuration": {plain, true, custom, true},
	} {
		t.Run(name, func(t *testing.T) {
			conn, err := DialTLS(tc.target, tc.plaintext, ClientOptions{TLS: tc.tls, TrustStatus: true})
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			_, err = healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{})
			// The server implements no method, so Unimplemented is its answer.
			if reached := status.Code(err) == codes.Unimplemented; reached != tc.reached {
				t.Errorf("reached = %v, want %v: %v", reached, tc.reached, err)
			}
		})
	}
	if custom.MinVersion != 0 {
		t.Error("the caller's TLS configuration changed")
	}
}
