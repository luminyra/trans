package trans

import (
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
)

func TestTrustProxies(t *testing.T) {
	trusted := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("::1/128")}
	for name, tc := range map[string]struct {
		remote, forwarded, want string
	}{
		"direct client":           {"203.0.113.7:4242", "198.51.100.1", "203.0.113.7:4242"},
		"through a proxy":         {"10.0.0.2:4242", "198.51.100.1", "198.51.100.1:0"},
		"through two proxies":     {"10.0.0.2:4242", "198.51.100.1, 10.0.0.3", "198.51.100.1:0"},
		"spoofed leftmost hop":    {"10.0.0.2:4242", "192.0.2.66, 198.51.100.1", "198.51.100.1:0"},
		"only proxies":            {"10.0.0.2:4242", "10.0.0.9", "10.0.0.9:0"},
		"no header":               {"10.0.0.2:4242", "", "10.0.0.2:0"},
		"garbled hop":             {"10.0.0.2:4242", "198.51.100.1, nope", "10.0.0.2:0"},
		"IPv4-mapped":             {"[::ffff:10.0.0.2]:4242", "198.51.100.1", "198.51.100.1:0"},
		"IPv6 proxy and client":   {"[::1]:4242", "2001:db8::1", "[2001:db8::1]:0"},
		"unparseable remote addr": {"pipe", "198.51.100.1", "pipe"},
	} {
		r := httptest.NewRequest("GET", "/x", nil)
		r.RemoteAddr = tc.remote
		if tc.forwarded != "" {
			r.Header.Set("X-Forwarded-For", tc.forwarded)
		}
		var got string
		mux := http.NewServeMux()
		mux.HandleFunc("GET /x", func(_ http.ResponseWriter, r *http.Request) { got = r.RemoteAddr })
		TrustProxies(trusted...)(mux).ServeHTTP(httptest.NewRecorder(), r)
		if got != tc.want {
			t.Errorf("%s: RemoteAddr %q, want %q", name, got, tc.want)
		}
		if r.Pattern != "GET /x" {
			t.Errorf("%s: pattern %q did not reach the outer request", name, r.Pattern)
		}
	}
}

func TestTrustProxiesWithoutPrefixes(t *testing.T) {
	h := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	if got := TrustProxies()(h); got == nil {
		t.Fatal("nil handler")
	}
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("X-Forwarded-For", "198.51.100.1")
	var seen string
	TrustProxies()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { seen = r.RemoteAddr })).ServeHTTP(httptest.NewRecorder(), r)
	if seen != r.RemoteAddr {
		t.Fatalf("RemoteAddr changed to %q", seen)
	}
}
