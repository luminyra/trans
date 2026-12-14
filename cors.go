package trans

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

// CORSConfig configures [CORS]. The zero value admits no origin.
type CORSConfig struct {
	// AllowedOrigins lists the origins that may read responses, such as
	// "https://app.example.com" or "http://localhost:5173": a scheme, a host
	// and an optional port, without a path. "https://*.example.com" admits
	// every subdomain of example.com, however deep, over https, but not
	// example.com itself. "*" admits every origin and cannot be combined
	// with AllowCredentials. "null" admits sandboxed documents and files;
	// list it only if you mean to.
	AllowedOrigins []string

	// AllowOrigin, when set, decides origins that AllowedOrigins does not
	// list, such as the origins each tenant registered. It runs for every
	// cross-origin request that the list does not admit.
	AllowOrigin func(r *http.Request, origin string) bool

	// AllowedMethods lists the methods a preflight admits. Nil or empty
	// means GET, HEAD and POST. "*" admits every method.
	AllowedMethods []string

	// AllowedHeaders lists the request headers a preflight admits, in any
	// case. Nil or empty means Accept, Accept-Language, Content-Language and
	// Content-Type. A JSON API needs Content-Type, and an API that takes a
	// bearer token needs Authorization. "*" admits every header.
	AllowedHeaders []string

	// ExposedHeaders lists the response headers, beyond the CORS-safelisted
	// ones, that scripts may read, such as ETag or Location.
	ExposedHeaders []string

	// AllowCredentials lets browsers send cookies and HTTP authentication
	// with cross-origin requests and expose the responses.
	AllowCredentials bool

	// MaxAge is how long browsers may cache a preflight result, in whole
	// seconds. Zero leaves the browser's default of five seconds; browsers
	// cap it, Chromium at two hours.
	MaxAge time.Duration
}

// Validate reports every invalid setting, so that github.com/luminyra/conf
// rejects a bad configuration when it loads. CORS checks the same.
func (cfg CORSConfig) Validate() error {
	var problems []error
	for _, origin := range cfg.AllowedOrigins {
		switch {
		case origin == "*":
			if cfg.AllowCredentials {
				problems = append(problems, errors.New(`origin "*" cannot be combined with credentials; list the origins`))
			}
		case origin == "null":
		default:
			if err := checkOrigin(origin); err != nil {
				problems = append(problems, err)
			}
		}
	}
	for _, method := range cfg.AllowedMethods {
		if method != "*" && !validToken(method) {
			problems = append(problems, fmt.Errorf("method %q is not a valid token", method))
		}
	}
	for _, header := range slices.Concat(cfg.AllowedHeaders, cfg.ExposedHeaders) {
		if header != "*" && !validToken(header) {
			problems = append(problems, fmt.Errorf("header %q is not a valid token", header))
		}
	}
	if cfg.MaxAge < 0 {
		problems = append(problems, fmt.Errorf("max age must not be negative, got %s", cfg.MaxAge))
	}
	if len(problems) > 0 {
		return fmt.Errorf("trans: invalid CORS config: %w", errors.Join(problems...))
	}
	return nil
}

// checkOrigin checks an origin of AllowedOrigins other than "*" and "null".
func checkOrigin(origin string) error {
	scheme, host, ok := strings.Cut(origin, "://")
	if !ok || scheme == "" || !validToken(scheme) {
		return fmt.Errorf("origin %q must be a scheme, a host and an optional port", origin)
	}
	host = strings.TrimPrefix(host, "*.")
	if host == "" || strings.ContainsAny(host, "/?#@* ") {
		return fmt.Errorf("origin %q must be a scheme, a host and an optional port, without a path", origin)
	}
	return nil
}

// validToken reports whether s is an RFC 9110 token, as method and header
// names are.
func validToken(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if c <= ' ' || c >= 0x7f || strings.IndexByte(`"(),/:;<=>?@[\]{}`, c) >= 0 {
			return false
		}
	}
	return true
}

// CORS returns middleware that implements cross-origin resource sharing for
// browsers. A request from an admitted origin gets the CORS response headers,
// and a preflight, an OPTIONS request with Access-Control-Request-Method, is
// answered with 204 and does not reach the handler. A preflight from an
// origin that is not admitted, or for a method or header that is not, gets a
// 403 problem. Any other request reaches the handler as it is, without CORS
// headers, so the browser keeps the response from the page; same-origin
// requests, which may carry Origin too, are unaffected.
//
// CORS lets a page read responses; it does not stop requests. Keep
// http.CrossOriginProtection or tokens against cross-site request forgery.
// The header values are computed once, so an admitted request costs no
// allocations. CORS panics if cfg is invalid; check it first with
// [CORSConfig.Validate] when it comes from configuration.
func CORS(cfg CORSConfig) Middleware {
	if err := cfg.Validate(); err != nil {
		panic(err.Error())
	}
	c := newCORS(cfg)
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { c.serve(w, r, next) })
	}
}

// Header values are assigned to responses as shared slices: each has a
// capacity equal to its length, so a handler that appends a value copies it.
type cors struct {
	exact         map[string]bool
	suffixes      []wildcardOrigin
	any           bool
	allowOrigin   func(*http.Request, string) bool
	methods       map[string]bool // nil admits every method
	headers       map[string]bool // nil admits every header
	allowMethods  []string
	credentials   []string
	exposed       []string
	maxAge        []string
	preflightVary []string
}

// wildcardOrigin is "scheme://*.suffix", split into "scheme://" and ".suffix".
type wildcardOrigin struct{ prefix, suffix string }

var (
	varyOrigin = []string{"Origin"}
	anyOrigin  = []string{"*"}
)

func newCORS(cfg CORSConfig) *cors {
	c := &cors{exact: make(map[string]bool), allowOrigin: cfg.AllowOrigin}
	for _, origin := range cfg.AllowedOrigins {
		origin = strings.ToLower(origin)
		if origin == "*" {
			c.any = true
		} else if scheme, host, _ := strings.Cut(origin, "://"); strings.HasPrefix(host, "*.") {
			c.suffixes = append(c.suffixes, wildcardOrigin{scheme + "://", host[1:]})
		} else {
			c.exact[origin] = true
		}
	}
	methods := cmpSlice(cfg.AllowedMethods, []string{http.MethodGet, http.MethodHead, http.MethodPost})
	if !slices.Contains(methods, "*") {
		c.methods = make(map[string]bool, len(methods))
		for _, m := range methods {
			c.methods[m] = true
		}
		c.allowMethods = headerValue(strings.Join(methods, ", "))
	}
	headers := cmpSlice(cfg.AllowedHeaders, []string{"Accept", "Accept-Language", "Content-Language", "Content-Type"})
	if !slices.Contains(headers, "*") {
		c.headers = make(map[string]bool, len(headers))
		for _, h := range headers {
			c.headers[strings.ToLower(h)] = true
		}
	}
	if cfg.AllowCredentials {
		c.credentials = headerValue("true")
	}
	if len(cfg.ExposedHeaders) > 0 {
		c.exposed = headerValue(strings.Join(cfg.ExposedHeaders, ", "))
	}
	if seconds := int64(cfg.MaxAge / time.Second); seconds > 0 {
		c.maxAge = headerValue(strconv.FormatInt(seconds, 10))
	}
	c.preflightVary = headerValue("Origin, Access-Control-Request-Method, Access-Control-Request-Headers")
	return c
}

func cmpSlice(s, fallback []string) []string {
	if len(s) == 0 {
		return fallback
	}
	return s
}

func headerValue(v string) []string { return []string{v} }

func (c *cors) serve(w http.ResponseWriter, r *http.Request, next http.Handler) {
	h := w.Header()
	origins := r.Header["Origin"]
	preflight := r.Method == http.MethodOptions && len(origins) > 0 && r.Header.Get("Access-Control-Request-Method") != ""
	if preflight {
		addVary(h, c.preflightVary)
	} else {
		// A response to a request without Origin may be cached and served
		// to one with it, so it varies too.
		addVary(h, varyOrigin)
	}
	allowed := c.allowedOrigin(r, origins)
	if !preflight {
		if allowed != nil {
			c.setCommon(h, allowed)
			setHeader(h, "Access-Control-Expose-Headers", c.exposed)
		}
		next.ServeHTTP(w, r)
		return
	}
	method := r.Header["Access-Control-Request-Method"]
	if allowed == nil || len(method) != 1 || !c.allowedMethod(method[0]) || !c.allowedHeaders(r.Header["Access-Control-Request-Headers"]) {
		WriteError(w, r, requestStatus(http.StatusForbidden))
		return
	}
	c.setCommon(h, allowed)
	if c.allowMethods != nil {
		h["Access-Control-Allow-Methods"] = c.allowMethods
	} else {
		h["Access-Control-Allow-Methods"] = method
	}
	if requested := r.Header["Access-Control-Request-Headers"]; len(requested) > 0 {
		h["Access-Control-Allow-Headers"] = requested
	}
	setHeader(h, "Access-Control-Max-Age", c.maxAge)
	w.WriteHeader(http.StatusNoContent)
}

func (c *cors) setCommon(h http.Header, origin []string) {
	h["Access-Control-Allow-Origin"] = origin
	setHeader(h, "Access-Control-Allow-Credentials", c.credentials)
}

func setHeader(h http.Header, key string, value []string) {
	if value != nil {
		h[key] = value
	}
}

// addVary adds value to the Vary header without allocating when the
// response has none yet.
func addVary(h http.Header, value []string) {
	if existing := h["Vary"]; len(existing) > 0 {
		h["Vary"] = append(existing, value...)
		return
	}
	h["Vary"] = value
}

// allowedOrigin returns the Access-Control-Allow-Origin value for a request
// with the given Origin values, or nil if the origin is not admitted.
func (c *cors) allowedOrigin(r *http.Request, origins []string) []string {
	if len(origins) != 1 || origins[0] == "" {
		return nil
	}
	origin := origins[0]
	if c.any {
		return anyOrigin
	}
	if c.exact[origin] {
		return origins
	}
	for _, w := range c.suffixes {
		if len(origin) > len(w.prefix)+len(w.suffix) && strings.HasPrefix(origin, w.prefix) && strings.HasSuffix(origin, w.suffix) &&
			subdomain(origin[len(w.prefix):len(origin)-len(w.suffix)]) {
			return origins
		}
	}
	if c.allowOrigin != nil && c.allowOrigin(r, origin) {
		return origins
	}
	return nil
}

// subdomain reports whether s is one or more DNS labels in lowercase, as
// browsers serialize origins.
func subdomain(s string) bool {
	if s[0] == '.' || s[len(s)-1] == '.' || strings.Contains(s, "..") {
		return false
	}
	for i := range len(s) {
		c := s[i]
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '.') {
			return false
		}
	}
	return true
}

func (c *cors) allowedMethod(method string) bool {
	return c.methods == nil || c.methods[method]
}

// allowedHeaders reports whether every header named in the
// Access-Control-Request-Headers values is admitted.
func (c *cors) allowedHeaders(values []string) bool {
	if c.headers == nil {
		return true
	}
	for _, value := range values {
		for name := range strings.SplitSeq(value, ",") {
			name = strings.TrimSpace(name)
			if name == "" {
				continue
			}
			if !c.headers[name] && !c.headers[strings.ToLower(name)] {
				return false
			}
		}
	}
	return true
}
