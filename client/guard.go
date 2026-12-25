package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/luminyra/resil"
)

// ErrBlocked is matched by the error with which a [Guard] refuses a
// destination. The error also matches resil.ErrRejected, so [Retry]
// does not retry it and [Breaker] does not count it.
var ErrBlocked = errors.New("trans: destination blocked")

// DefaultMaxRedirects is how many redirects a [Guard]'s client follows when
// GuardConfig.MaxRedirects is zero.
const DefaultMaxRedirects = 5

// GuardConfig configures a [Guard]. The zero value blocks every address that
// is not public unicast and allows any port.
type GuardConfig struct {
	// Allow lists prefixes that are reachable although the built-in rules
	// block them, such as a partner's private network or 127.0.0.0/8 in
	// tests. Deny takes precedence.
	Allow []netip.Prefix

	// Deny lists further prefixes to block, such as your own public ranges
	// or a cloud provider's metadata address that is not link-local.
	Deny []netip.Prefix

	// Ports, when not empty, lists the only ports that may be reached, such
	// as 80 and 443.
	Ports []uint16

	// MaxRedirects is how many redirects CheckRedirect follows. Zero means
	// DefaultMaxRedirects; a negative value follows none, and the client
	// returns the redirect response itself.
	MaxRedirects int
}

// Validate reports every invalid setting.
func (cfg GuardConfig) Validate() error {
	var problems []error
	for _, p := range slices.Concat(cfg.Allow, cfg.Deny) {
		if !p.IsValid() {
			problems = append(problems, fmt.Errorf("prefix %s is not valid", p))
		}
	}
	if slices.Contains(cfg.Ports, 0) {
		problems = append(problems, errors.New("port 0 cannot be allowed"))
	}
	return errors.Join(problems...)
}

// Guard keeps outbound connections away from internal addresses, for
// clients that fetch URLs users supply: webhooks to tenant endpoints, link
// previews, avatars by URL. Without it, such a URL can name
// http://169.254.169.254/ and read the cloud's instance credentials, or
// reach an admin port on localhost (server-side request forgery).
//
// The guard checks the address a connection is about to be made to, after
// DNS resolution, in the dialer's Control hook. A host name that resolves to
// a public address when the URL is checked and to 127.0.0.1 when it is
// fetched (DNS rebinding) is still caught, and so is every redirect, since
// each one dials anew. It blocks, unless Allow lists them:
//
//   - loopback (127.0.0.0/8, ::1) and unspecified addresses (0.0.0.0/8, ::)
//   - private networks (10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16) and
//     unique local IPv6 (fc00::/7)
//   - link-local addresses (169.254.0.0/16, which holds the cloud metadata
//     service, and fe80::/10)
//   - shared address space for carrier-grade NAT (100.64.0.0/10)
//   - multicast, broadcast and reserved ranges (224.0.0.0/4, 240.0.0.0/4,
//     ff00::/8), documentation and benchmarking ranges, the IETF protocol
//     assignments (192.0.0.0/24), deprecated site-local IPv6 and Teredo
//   - IPv4 addresses written as IPv6: IPv4-mapped (::ffff:127.0.0.1),
//     IPv4-compatible, and the IPv4 address inside a NAT64 (64:ff9b::/96),
//     IPv4-translated (::ffff:0:127.0.0.1) or 6to4 (2002::/16) address,
//     checked like the IPv4 address itself
//
// Only TCP and UDP connections to IP addresses are made.
//
// A proxy defeats the check: the guard sees the connection to the proxy,
// and the proxy resolves and connects to the target. Transport therefore
// sets no proxy. If outbound traffic must go through one, the proxy has to
// enforce the same policy, as Stripe's Smokescreen does.
//
// A Guard is safe for concurrent use.
type Guard struct {
	allow, deny  []netip.Prefix
	ports        []uint16
	maxRedirects int
	dialer       *net.Dialer
}

// NewGuard returns a Guard for cfg, or an error if cfg is invalid.
func NewGuard(cfg GuardConfig) (*Guard, error) {
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("trans: invalid guard config: %w", err)
	}
	g := &Guard{
		allow: masked(cfg.Allow), deny: masked(cfg.Deny), ports: slices.Clone(cfg.Ports),
		maxRedirects: cfg.MaxRedirects,
	}
	if g.maxRedirects == 0 {
		g.maxRedirects = DefaultMaxRedirects
	}
	// The same timeouts as http.DefaultTransport's dialer.
	g.dialer = &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second, Control: g.Control}
	return g, nil
}

func masked(prefixes []netip.Prefix) []netip.Prefix {
	out := make([]netip.Prefix, len(prefixes))
	for i, p := range prefixes {
		if p.Addr().Is4In6() && p.Bits() >= 96 {
			p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
		}
		out[i] = p.Masked()
	}
	return out
}

// Control checks the address a connection is about to be made to. Set it as
// a net.Dialer's Control to guard a dialer of your own; it is called with
// the resolved address of each attempt.
func (g *Guard) Control(network, address string, _ syscall.RawConn) error {
	switch network {
	case "tcp", "tcp4", "tcp6", "udp", "udp4", "udp6":
	default:
		return &blockedError{dest: address, reason: "network " + network + " is not allowed"}
	}
	addr, err := netip.ParseAddrPort(address)
	if err != nil {
		return &blockedError{dest: address, reason: "not an IP address and port"}
	}
	return g.CheckAddr(addr)
}

// CheckAddr returns an error matching [ErrBlocked] if a connection to addr
// is not allowed: its IP address is blocked or its port is not listed.
func (g *Guard) CheckAddr(addr netip.AddrPort) error {
	if reason := g.blocked(addr.Addr()); reason != "" {
		return &blockedError{dest: addr.String(), reason: reason}
	}
	if reason := g.blockedPort(addr.Port()); reason != "" {
		return &blockedError{dest: addr.String(), reason: reason}
	}
	return nil
}

// blockedPort returns why port may not be reached, or "" if it may.
func (g *Guard) blockedPort(port uint16) string {
	if len(g.ports) > 0 && !slices.Contains(g.ports, port) {
		return "port " + strconv.Itoa(int(port)) + " is not allowed"
	}
	return ""
}

// CheckURL returns an error matching [ErrBlocked] if u cannot be fetched
// through the guard: its scheme is not http or https, it has no host, its
// port is not allowed, or its host is a blocked IP address, localhost, which
// is one, or an IP address in an unusual form such as 127.1. Another host name
// is not resolved, since what it resolves to may change before the fetch; the
// dialer checks the address then. Use CheckURL to reject a webhook URL when
// it is registered, and as an early check before a fetch.
//
// It goes by how a host is written, and so refuses two that the dialer would
// reach: localhost when Allow lists [::1] alone, and not 127.0.0.1; and a name
// whose last label is a number, as that of an unusual IP address is, such as
// the container stack_web.1. Allow 127.0.0.0/8 too, or write the address, for
// the one, and use another name for the other.
func (g *Guard) CheckURL(u *url.URL) error {
	if u == nil {
		return &blockedError{dest: "nil URL", reason: "no URL"}
	}
	var defaultPort uint16
	switch u.Scheme {
	case "http":
		defaultPort = 80
	case "https":
		defaultPort = 443
	default:
		return &blockedError{dest: u.Redacted(), reason: "scheme " + strconv.Quote(u.Scheme) + " is not http or https"}
	}
	host := u.Hostname()
	if host == "" {
		return &blockedError{dest: u.Redacted(), reason: "no host"}
	}
	port := defaultPort
	if p := u.Port(); p != "" {
		n, err := strconv.ParseUint(p, 10, 16)
		if err != nil || n == 0 {
			return &blockedError{dest: u.Redacted(), reason: "invalid port"}
		}
		port = uint16(n)
	}
	if reason := g.blockedPort(port); reason != "" {
		return &blockedError{dest: u.Redacted(), reason: reason}
	}
	name := strings.ToLower(strings.TrimSuffix(host, "."))
	if name == "localhost" || strings.HasSuffix(name, ".localhost") {
		name = "127.0.0.1" // which RFC 6761 has it stand for everywhere.
	}
	ip, err := netip.ParseAddr(name)
	switch {
	case err == nil:
		if reason := g.blocked(ip); reason != "" {
			return &blockedError{dest: u.Redacted(), reason: reason}
		}
	case numeric(name):
		return &blockedError{dest: u.Redacted(), reason: "the IP address is not in its usual form"}
	}
	return nil
}

// numeric reports whether host ends in a number, as no host name does: it is an
// IP address in a form that some programs read and others do not, such as
// 127.1, 0x7f000001 or 2130706433.
func numeric(host string) bool {
	last := host[strings.LastIndexByte(host, '.')+1:]
	if hex, ok := strings.CutPrefix(last, "0x"); ok {
		return strings.Trim(hex, "0123456789abcdef") == ""
	}
	return strings.Trim(last, "0123456789") == ""
}

// DialContext dials address through the guard. Use it as an http.Transport's
// DialContext, or call Transport.
func (g *Guard) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return g.dialer.DialContext(ctx, network, address)
}

// Transport returns a copy of base that dials through the guard and uses no
// proxy. A nil base copies http.DefaultTransport. The dial functions of
// base, such as DialTLSContext, are dropped, since they would bypass the
// guard.
func (g *Guard) Transport(base *http.Transport) *http.Transport {
	if base == nil {
		if dt, ok := http.DefaultTransport.(*http.Transport); ok {
			base = dt
		} else {
			base = &http.Transport{ForceAttemptHTTP2: true, TLSHandshakeTimeout: 10 * time.Second}
		}
	}
	t := base.Clone()
	t.Proxy = nil
	t.DialContext = g.DialContext
	//lint:ignore SA1019 clear the deprecated hooks too, or they would bypass the guard's dialer
	t.Dial = nil
	t.DialTLSContext = nil
	//lint:ignore SA1019 clear the deprecated hooks too, or they would bypass the guard's dialer
	t.DialTLS = nil
	return t
}

// CheckRedirect is an http.Client's CheckRedirect for a guarded client: it
// follows up to MaxRedirects redirects, each to a URL that CheckURL accepts.
// The dialer checks the address of each hop as well.
func (g *Guard) CheckRedirect(req *http.Request, via []*http.Request) error {
	if g.maxRedirects < 0 {
		return http.ErrUseLastResponse
	}
	if len(via) > g.maxRedirects {
		return fmt.Errorf("trans: stopped after %d redirects", g.maxRedirects)
	}
	return g.CheckURL(req.URL)
}

// Client returns an http.Client whose transport is Transport(base) and that
// checks redirects with CheckRedirect. Set its Timeout, or wrap its
// Transport with [Chain], as for any client:
//
//	guard, _ := client.NewGuard(client.GuardConfig{Ports: []uint16{80, 443}})
//	c := guard.Client(nil)
//	c.Timeout = 10 * time.Second
//	c.Transport = client.Chain(c.Transport, client.Retry(resil.Retry{}))
func (g *Guard) Client(base *http.Transport) *http.Client {
	return &http.Client{Transport: g.Transport(base), CheckRedirect: g.CheckRedirect}
}

// blocked returns why ip may not be reached, or "" if it may.
func (g *Guard) blocked(ip netip.Addr) string {
	if !ip.IsValid() {
		return "no address"
	}
	ip = ip.WithZone("").Unmap()
	for _, p := range g.deny {
		if p.Contains(ip) {
			return ip.String() + " is denied"
		}
	}
	for _, p := range g.allow {
		if p.Contains(ip) {
			return ""
		}
	}
	if v4, ok := embeddedIPv4(ip); ok {
		return g.blocked(v4)
	}
	if reason := builtinBlock(ip); reason != "" {
		return ip.String() + " is " + reason
	}
	return ""
}

// embeddedIPv4 returns the IPv4 address that a NAT64, IPv4-translated or
// 6to4 address carries, which is where a packet to it ends up.
func embeddedIPv4(ip netip.Addr) (netip.Addr, bool) {
	if !ip.Is6() {
		return netip.Addr{}, false
	}
	b := ip.As16()
	switch {
	case nat64.Contains(ip), translated.Contains(ip):
		return netip.AddrFrom4([4]byte(b[12:16])), true
	case sixToFour.Contains(ip):
		return netip.AddrFrom4([4]byte(b[2:6])), true
	}
	return netip.Addr{}, false
}

var (
	nat64      = netip.MustParsePrefix("64:ff9b::/96")
	translated = netip.MustParsePrefix("::ffff:0:0:0/96")
	sixToFour  = netip.MustParsePrefix("2002::/16")
)

// reserved lists the special-purpose ranges, from the IANA registries, that
// the netip predicates do not cover.
var reserved = []struct {
	prefix netip.Prefix
	reason string
}{
	{netip.MustParsePrefix("0.0.0.0/8"), "a this-network address"},
	{netip.MustParsePrefix("100.64.0.0/10"), "shared address space for carrier-grade NAT"},
	{netip.MustParsePrefix("192.0.0.0/24"), "reserved for IETF protocol assignments"},
	{netip.MustParsePrefix("192.0.2.0/24"), "reserved for documentation"},
	{netip.MustParsePrefix("192.88.99.0/24"), "a deprecated 6to4 relay address"},
	{netip.MustParsePrefix("198.18.0.0/15"), "reserved for benchmarking"},
	{netip.MustParsePrefix("198.51.100.0/24"), "reserved for documentation"},
	{netip.MustParsePrefix("203.0.113.0/24"), "reserved for documentation"},
	{netip.MustParsePrefix("240.0.0.0/4"), "reserved"}, // and the broadcast address
	{netip.MustParsePrefix("::/96"), "an IPv4-compatible address"},
	{netip.MustParsePrefix("64:ff9b:1::/48"), "a local-use NAT64 address"},
	{netip.MustParsePrefix("100::/64"), "a discard-only address"},
	{netip.MustParsePrefix("2001::/32"), "a Teredo address"},
	{netip.MustParsePrefix("2001:2::/48"), "reserved for benchmarking"},
	{netip.MustParsePrefix("2001:db8::/32"), "reserved for documentation"},
	{netip.MustParsePrefix("fec0::/10"), "a site-local address"},
}

// builtinBlock returns why the built-in rules block ip, or "".
func builtinBlock(ip netip.Addr) string {
	switch {
	case ip.IsUnspecified():
		return "unspecified"
	case ip.IsLoopback():
		return "loopback"
	case ip.IsPrivate():
		return "private"
	case ip.IsLinkLocalUnicast():
		return "link-local"
	case ip.IsMulticast():
		return "multicast"
	}
	for _, r := range reserved {
		if r.prefix.Contains(ip) {
			return r.reason
		}
	}
	return ""
}

// blockedError is a destination a Guard refused.
type blockedError struct{ dest, reason string }

func (e *blockedError) Error() string {
	return "trans: destination " + e.dest + " blocked: " + e.reason
}

func (e *blockedError) Is(target error) bool {
	return target == ErrBlocked || target == resil.ErrRejected
}
