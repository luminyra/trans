package trans

import (
	"net/http"
	"net/netip"
	"slices"
	"strings"
)

// TrustProxies returns middleware that attributes requests from trusted
// proxies to their clients. A request whose RemoteAddr is in one of the
// trusted prefixes gets, as its RemoteAddr, the rightmost X-Forwarded-For
// address that is not itself trusted, with port 0, so that handlers, access
// logs and rate limits see the client. Every other request keeps its
// RemoteAddr, and X-Forwarded-For from anywhere else is ignored.
//
// A garbled address in X-Forwarded-For ends the search at the last address
// known to be real. Without trusted prefixes the middleware changes nothing.
func TrustProxies(trusted ...netip.Prefix) Middleware {
	return func(next http.Handler) http.Handler {
		if len(trusted) == 0 {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ip, forwarded := clientIP(r, trusted)
			if !forwarded {
				next.ServeHTTP(w, r)
				return
			}
			inner := *r
			inner.RemoteAddr = netip.AddrPortFrom(ip, 0).String()
			next.ServeHTTP(w, &inner)
			// A ServeMux inside sets the pattern on the copy; hand it back
			// to the middleware outside.
			r.Pattern = inner.Pattern
		})
	}
}

// clientIP returns the client of a request from a trusted proxy and true,
// or false when the request's address stands.
func clientIP(r *http.Request, trusted []netip.Prefix) (netip.Addr, bool) {
	peer, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil {
		return netip.Addr{}, false
	}
	ip := peer.Addr().Unmap()
	if !isTrusted(ip, trusted) {
		return netip.Addr{}, false
	}
	hops := strings.Split(strings.Join(r.Header.Values("X-Forwarded-For"), ","), ",")
	for _, value := range slices.Backward(hops) {
		hop, err := netip.ParseAddr(strings.TrimSpace(value))
		if err != nil {
			break // A garbled list: keep the last address known to be real.
		}
		if ip = hop.Unmap(); !isTrusted(ip, trusted) {
			break
		}
	}
	return ip, true
}

func isTrusted(ip netip.Addr, trusted []netip.Prefix) bool {
	for _, p := range trusted {
		if p.Contains(ip) {
			return true
		}
	}
	return false
}
