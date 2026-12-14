package rest

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// testCertificate returns a self-signed certificate for 127.0.0.1 and a
// pool that trusts it.
func testCertificate(t testing.TB) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "rest test"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IsCA:         true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool
}

// protoHandler answers with the HTTP version of the request.
var protoHandler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(r.Proto)) })

func startServer(t *testing.T, opts ServerOptions) *Server {
	t.Helper()
	opts.GRPCAddr, opts.HTTPAddr = "127.0.0.1:0", "127.0.0.1:0"
	opts.Handlers = map[string]http.Handler{"GET /proto": protoHandler}
	server := NewServer(opts)
	if err := server.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	return server
}

func fetchProto(t *testing.T, client *http.Client, url string) string {
	t.Helper()
	resp, err := client.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return string(body)
}

// With TLSConfig the server negotiates HTTP/2 with ALPN and still serves
// HTTP/1 clients, and GetCertificate supplies the certificate per handshake.
func TestServerTLS(t *testing.T) {
	cert, pool := testCertificate(t)
	var handshakes atomic.Int32
	server := startServer(t, ServerOptions{
		TLSConfig: &tls.Config{GetCertificate: func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
			handshakes.Add(1)
			return &cert, nil
		}},
		HTTP2: &http.HTTP2Config{MaxConcurrentStreams: 16},
	})
	url := "https://" + server.HTTPAddr().String() + "/proto"
	for _, tc := range []struct {
		protocols func(*http.Protocols)
		want      string
	}{
		{func(p *http.Protocols) { p.SetHTTP2(true) }, "HTTP/2.0"},
		{func(p *http.Protocols) { p.SetHTTP1(true) }, "HTTP/1.1"},
	} {
		var protocols http.Protocols
		tc.protocols(&protocols)
		client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool}, Protocols: &protocols}}
		if got := fetchProto(t, client, url); got != tc.want {
			t.Errorf("protocol = %q, want %q", got, tc.want)
		}
		client.CloseIdleConnections()
	}
	if handshakes.Load() != 2 {
		t.Errorf("GetCertificate ran %d times, want 2", handshakes.Load())
	}
	if server.http.HTTP2.MaxConcurrentStreams != 16 {
		t.Error("HTTP2 settings were not applied")
	}
}

// UnencryptedHTTP2 accepts HTTP/2 with prior knowledge over plain TCP.
func TestServerH2C(t *testing.T) {
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	server := startServer(t, ServerOptions{Protocols: &protocols})
	url := "http://" + server.HTTPAddr().String() + "/proto"

	var h2c http.Protocols
	h2c.SetUnencryptedHTTP2(true)
	client := &http.Client{Transport: &http.Transport{Protocols: &h2c}}
	defer client.CloseIdleConnections()
	if got := fetchProto(t, client, url); got != "HTTP/2.0" {
		t.Errorf("h2c protocol = %q", got)
	}
	if got := fetchProto(t, http.DefaultClient, url); got != "HTTP/1.1" {
		t.Errorf("HTTP/1 protocol = %q", got)
	}
}

func TestServerMaxHeaderBytes(t *testing.T) {
	server := startServer(t, ServerOptions{MaxHeaderBytes: 1 << 10})
	req, _ := http.NewRequest("GET", "http://"+server.HTTPAddr().String()+"/proto", nil)
	req.Header.Set("X-Large", strings.Repeat("a", 8<<10))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Errorf("status = %d, want 431", resp.StatusCode)
	}
}

// A TLSConfig without a certificate source fails Start before listening.
func TestServerTLSWithoutCertificate(t *testing.T) {
	server := NewServer(ServerOptions{GRPCAddr: "127.0.0.1:0", HTTPAddr: "127.0.0.1:0", TLSConfig: &tls.Config{}})
	if err := server.Start(t.Context()); err == nil || server.GRPCAddr() != nil {
		t.Fatalf("Start = %v, gRPC address %v", err, server.GRPCAddr())
	}
}
