package client

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/resil"
)

func mustGuard(t *testing.T, cfg GuardConfig) *Guard {
	t.Helper()
	g, err := NewGuard(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func TestGuardCheckAddr(t *testing.T) {
	g := mustGuard(t, GuardConfig{})
	blocked := []string{
		"127.0.0.1", "127.255.255.254", "::1", "0.0.0.0", "0.1.2.3", "::",
		"10.0.0.1", "172.16.0.1", "172.31.255.255", "192.168.1.1", "fc00::1", "fd12:3456::1",
		"169.254.169.254", "169.254.0.1", "fe80::1", "fe80::1%eth0",
		"100.64.0.1", "100.127.255.255",
		"224.0.0.1", "239.255.255.250", "ff02::1", "ff05::2",
		"255.255.255.255", "240.0.0.1",
		"192.0.0.8", "192.0.2.1", "198.51.100.1", "203.0.113.9", "198.18.0.1", "192.88.99.1",
		"::ffff:127.0.0.1", "::ffff:10.0.0.1", "::ffff:169.254.169.254", "::ffff:0.0.0.0",
		"::127.0.0.1", "::a00:1",
		"64:ff9b::7f00:1", "64:ff9b::a9fe:a9fe", "64:ff9b:1::1",
		"::ffff:0:127.0.0.1", "::ffff:0:10.0.0.1", "::ffff:0:169.254.169.254", "::ffff:0:0.0.0.0",
		"2002:7f00:1::", "2002:a9fe:a9fe::1",
		"2001::1", "2001:db8::1", "2001:2::1", "100::1", "fec0::1",
	}
	for _, s := range blocked {
		addr := netip.AddrPortFrom(netip.MustParseAddr(s), 443)
		err := g.CheckAddr(addr)
		if !errors.Is(err, ErrBlocked) || !errors.Is(err, resil.ErrRejected) {
			t.Errorf("CheckAddr(%s) = %v, want blocked", addr, err)
		}
	}
	allowed := []string{
		"8.8.8.8", "1.1.1.1", "100.63.255.255", "100.128.0.0", "172.32.0.1", "11.0.0.1",
		"2606:4700:4700::1111", "2a00:1450:4001::200e",
		"::ffff:8.8.8.8", "::ffff:0:8.8.8.8", "64:ff9b::808:808", "2002:808:808::1",
	}
	for _, s := range allowed {
		addr := netip.AddrPortFrom(netip.MustParseAddr(s), 443)
		if err := g.CheckAddr(addr); err != nil {
			t.Errorf("CheckAddr(%s) = %v, want allowed", addr, err)
		}
	}
	if err := g.CheckAddr(netip.AddrPort{}); !errors.Is(err, ErrBlocked) {
		t.Errorf("CheckAddr of the zero address = %v", err)
	}
	err := g.CheckAddr(netip.MustParseAddrPort("[::ffff:169.254.169.254]:80"))
	if err == nil || !strings.Contains(err.Error(), "169.254.169.254 is link-local") {
		t.Errorf("error does not name the address and the reason: %v", err)
	}
}

func TestGuardAllowDenyPorts(t *testing.T) {
	g := mustGuard(t, GuardConfig{
		Allow: []netip.Prefix{netip.MustParsePrefix("10.1.0.0/16"), netip.MustParsePrefix("::ffff:127.0.0.1/128")},
		Deny:  []netip.Prefix{netip.MustParsePrefix("10.1.2.0/24"), netip.MustParsePrefix("8.8.8.0/24")},
		Ports: []uint16{80, 443},
	})
	cases := []struct {
		addr string
		ok   bool
	}{
		{"10.1.0.1:443", true},
		{"[::ffff:10.1.0.1]:80", true},
		{"127.0.0.1:80", true},            // allowed in its IPv4-mapped form
		{"127.0.0.2:80", false},           // outside the allowed /32
		{"10.1.2.3:443", false},           // denied within an allowed prefix
		{"10.2.0.1:443", false},           // private, not allowed
		{"8.8.8.8:443", false},            // public, denied
		{"8.8.4.4:443", true},             // public
		{"8.8.4.4:8080", false},           // port not listed
		{"[64:ff9b::808:808]:443", false}, // the denied IPv4 address inside NAT64
		{"[::ffff:0:8.8.8.8]:443", false}, // and translated
		{"[::ffff:0:10.1.0.1]:80", true},
	}
	for _, c := range cases {
		err := g.CheckAddr(netip.MustParseAddrPort(c.addr))
		if (err == nil) != c.ok {
			t.Errorf("CheckAddr(%s) = %v, want ok=%v", c.addr, err, c.ok)
		}
	}
	if err := g.CheckAddr(netip.MustParseAddrPort("8.8.4.4:22")); err == nil || !strings.Contains(err.Error(), "port 22 is not allowed") {
		t.Errorf("port error = %v", err)
	}
}

func TestGuardConfigValidate(t *testing.T) {
	if err := (GuardConfig{}).Validate(); err != nil {
		t.Errorf("zero config: %v", err)
	}
	err := GuardConfig{Allow: []netip.Prefix{{}}, Deny: []netip.Prefix{{}}, Ports: []uint16{443, 0}}.Validate()
	if err == nil || strings.Count(err.Error(), "not valid") != 2 || !strings.Contains(err.Error(), "port 0") {
		t.Errorf("Validate = %v", err)
	}
	if _, err := NewGuard(GuardConfig{Ports: []uint16{0}}); err == nil || !strings.Contains(err.Error(), "trans: invalid guard config") {
		t.Errorf("NewGuard = %v", err)
	}
}

func TestGuardControl(t *testing.T) {
	g := mustGuard(t, GuardConfig{})
	if err := g.Control("tcp4", "93.184.215.14:443", nil); err != nil {
		t.Errorf("public address: %v", err)
	}
	for _, c := range []struct{ network, address string }{
		{"tcp6", "[::1]:443"},
		{"udp", "10.0.0.1:53"},
		{"unix", "/var/run/docker.sock"},
		{"tcp", "localhost:80"},
		{"ip4:icmp", "8.8.8.8"},
	} {
		if err := g.Control(c.network, c.address, nil); !errors.Is(err, ErrBlocked) {
			t.Errorf("Control(%s, %s) = %v, want blocked", c.network, c.address, err)
		}
	}
}

func TestGuardCheckURL(t *testing.T) {
	g := mustGuard(t, GuardConfig{Ports: []uint16{443, 8443}})
	for _, raw := range []string{"https://example.com/hook", "https://example.com:8443/hook", "https://93.184.215.14/", "https://user:pw@example.com/"} {
		if err := g.CheckURL(mustURL(t, raw)); err != nil {
			t.Errorf("CheckURL(%s) = %v", raw, err)
		}
	}
	for _, raw := range []string{
		"http://example.com/",             // port 80 not listed
		"https://example.com:22/",         // port not listed
		"https://example.com:0/",          // invalid port
		"https://example.com:99999/",      // invalid port
		"ftp://example.com/",              // scheme
		"file:///etc/passwd",              // scheme
		"https:///path",                   // no host
		"https://169.254.169.254/latest/", // metadata
		"https://[::ffff:127.0.0.1]/",     // mapped loopback
		"https://[fe80::1%25eth0]/",       // link-local with a zone
	} {
		if err := g.CheckURL(mustURL(t, raw)); !errors.Is(err, ErrBlocked) {
			t.Errorf("CheckURL(%s) = %v, want blocked", raw, err)
		}
	}
	if err := g.CheckURL(nil); !errors.Is(err, ErrBlocked) {
		t.Errorf("CheckURL(nil) = %v", err)
	}
	err := g.CheckURL(mustURL(t, "ftp://user:secret@example.com/"))
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Errorf("error shows the password: %v", err)
	}
	// What is certain to be internal, or that programs read differently, is
	// refused before anything is dialed. Another host name is left to the dialer.
	g = mustGuard(t, GuardConfig{})
	for _, host := range []string{"localhost", "LOCALHOST.", "db.localhost", "127.1", "0x7f000001", "2130706433", "0", "0x7f.0.0.0x1", "10.0.0.1."} {
		if err := g.CheckURL(mustURL(t, "http://"+host+"/")); !errors.Is(err, ErrBlocked) {
			t.Errorf("CheckURL(%s) = %v, want blocked", host, err)
		}
	}
	for _, host := range []string{"mylocalhost", "db.internal", "0x.example", "1.example.com", "8.8.8.8."} {
		if err := g.CheckURL(mustURL(t, "http://"+host+"/")); err != nil {
			t.Errorf("CheckURL(%s) = %v", host, err)
		}
	}
	local := mustGuard(t, GuardConfig{Allow: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}})
	if err := local.CheckURL(mustURL(t, "http://localhost:8080/")); err != nil {
		t.Errorf("CheckURL(localhost), allowed = %v", err)
	}
}

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func TestGuardClient(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Write([]byte("ok"))
	}))
	defer srv.Close()
	port := srv.URL[strings.LastIndex(srv.URL, ":")+1:]

	// Loopback is blocked by default, by address and by name: the name is
	// resolved first, and the address it resolves to is what is checked.
	client := mustGuard(t, GuardConfig{}).Client(nil)
	for _, target := range []string{srv.URL, "http://localhost:" + port} {
		resp, err := client.Get(target)
		if err == nil {
			resp.Body.Close()
			t.Fatalf("GET %s succeeded", target)
		}
		if !errors.Is(err, ErrBlocked) || !errors.Is(err, resil.ErrRejected) {
			t.Errorf("GET %s = %v, want blocked", target, err)
		}
	}
	if hits.Load() != 0 {
		t.Fatalf("server reached %d times", hits.Load())
	}

	// A blocked request is not retried.
	retried := &http.Client{
		Transport: Chain(mustGuard(t, GuardConfig{}).Transport(nil), Retry(resil.Retry{Attempts: 3, OnRetry: func(int, error, time.Duration) {
			t.Error("blocked request retried")
		}})),
	}
	if resp, err := retried.Get(srv.URL); err == nil {
		resp.Body.Close()
	}

	allowed := mustGuard(t, GuardConfig{Allow: []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}}).Client(nil)
	resp, err := allowed.Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || hits.Load() != 1 {
		t.Errorf("allowed GET = %d, hits %d", resp.StatusCode, hits.Load())
	}
}

func TestGuardTransport(t *testing.T) {
	g := mustGuard(t, GuardConfig{})
	base := &http.Transport{
		Proxy:          http.ProxyFromEnvironment,
		DialTLSContext: func(context.Context, string, string) (net.Conn, error) { return nil, errors.New("bypass") },
		MaxIdleConns:   7,
	}
	tr := g.Transport(base)
	if tr.Proxy != nil || tr.DialTLSContext != nil || tr.DialContext == nil || tr.MaxIdleConns != 7 {
		t.Errorf("Transport = %+v", tr)
	}
	if base.Proxy == nil || base.DialTLSContext == nil {
		t.Error("Transport changed its base")
	}

	saved := http.DefaultTransport
	defer func() { http.DefaultTransport = saved }()
	http.DefaultTransport = roundTripFunc(func(*http.Request) (*http.Response, error) { return nil, nil })
	if tr := g.Transport(nil); tr.DialContext == nil || !tr.ForceAttemptHTTP2 {
		t.Errorf("Transport(nil) without an *http.Transport default = %+v", tr)
	}
}

func TestGuardRedirects(t *testing.T) {
	loopback := []netip.Prefix{netip.MustParsePrefix("127.0.0.0/8")}
	final := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("final"))
	}))
	defer final.Close()
	var redirectTo atomic.Pointer[string]
	hops := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, _ := strconv.Atoi(r.URL.Query().Get("n"))
		if n > 0 {
			http.Redirect(w, r, "/?n="+strconv.Itoa(n-1), http.StatusFound)
			return
		}
		http.Redirect(w, r, *redirectTo.Load(), http.StatusFound)
	}))
	defer hops.Close()
	set := func(s string) { redirectTo.Store(&s) }

	get := func(client *http.Client, target string) (*http.Response, error) {
		resp, err := client.Get(target)
		if err == nil {
			resp.Body.Close()
		}
		return resp, err
	}

	// Each hop is checked: a redirect to the metadata service is refused
	// before it is dialed.
	client := mustGuard(t, GuardConfig{Allow: loopback}).Client(nil)
	set("http://169.254.169.254/latest/meta-data/")
	if _, err := get(client, hops.URL); !errors.Is(err, ErrBlocked) {
		t.Errorf("redirect to metadata = %v, want blocked", err)
	}
	set("gopher://example.com/")
	if _, err := get(client, hops.URL); !errors.Is(err, ErrBlocked) {
		t.Errorf("redirect to gopher = %v, want blocked", err)
	}
	set(final.URL)
	if resp, err := get(client, hops.URL); err != nil || resp.StatusCode != http.StatusOK {
		t.Errorf("allowed redirect = %v, %v", resp, err)
	}

	// A port allow-list applies to every hop.
	hopsPort, _ := strconv.Atoi(hops.URL[strings.LastIndex(hops.URL, ":")+1:])
	ported := mustGuard(t, GuardConfig{Allow: loopback, Ports: []uint16{uint16(hopsPort)}}).Client(nil)
	if _, err := get(ported, hops.URL); !errors.Is(err, ErrBlocked) || !strings.Contains(err.Error(), "is not allowed") {
		t.Errorf("redirect to an unlisted port = %v", err)
	}

	// At most MaxRedirects hops.
	limited := mustGuard(t, GuardConfig{Allow: loopback, MaxRedirects: 2}).Client(nil)
	if _, err := get(limited, hops.URL+"/?n=1"); err != nil { // two redirects
		t.Errorf("two redirects with MaxRedirects 2 = %v", err)
	}
	if _, err := get(limited, hops.URL+"/?n=2"); err == nil || !strings.Contains(err.Error(), "stopped after 2 redirects") {
		t.Errorf("three redirects with MaxRedirects 2 = %v", err)
	}
	if _, err := get(client, hops.URL+"/?n=5"); err == nil { // six redirects
		t.Error("six redirects followed by default")
	}

	// A negative MaxRedirects returns the redirect itself.
	none := mustGuard(t, GuardConfig{Allow: loopback, MaxRedirects: -1}).Client(nil)
	if resp, err := get(none, hops.URL); err != nil || resp.StatusCode != http.StatusFound {
		t.Errorf("MaxRedirects -1 = %v, %v, want the 302", resp, err)
	}
}

func BenchmarkGuardCheckAddr(b *testing.B) {
	g, _ := NewGuard(GuardConfig{Ports: []uint16{80, 443}})
	addr := netip.MustParseAddrPort("[2606:4700:4700::1111]:443")
	b.ReportAllocs()
	for b.Loop() {
		if err := g.CheckAddr(addr); err != nil {
			b.Fatal(err)
		}
	}
}
