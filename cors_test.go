package trans

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func corsRequest(method, origin string, headers ...string) *http.Request {
	r := httptest.NewRequest(method, "/v1/orders", nil)
	if origin != "" {
		r.Header.Set("Origin", origin)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		r.Header.Add(headers[i], headers[i+1])
	}
	return r
}

func preflight(origin, method string, headers ...string) *http.Request {
	return corsRequest("OPTIONS", origin, append([]string{"Access-Control-Request-Method", method}, headers...)...)
}

func TestCORSActualRequest(t *testing.T) {
	h := CORS(CORSConfig{
		AllowedOrigins:   []string{"https://app.example.com", "https://*.preview.example.com", "HTTP://Localhost:5173"},
		ExposedHeaders:   []string{"ETag", "Location"},
		AllowCredentials: true,
	})(ok)
	for _, tc := range []struct {
		origin string
		allow  bool
	}{
		{"https://app.example.com", true},
		{"http://localhost:5173", true},
		{"https://pr-12.preview.example.com", true},
		{"https://a.b.preview.example.com", true},
		{"https://preview.example.com", false},
		{"https://.preview.example.com", false},
		{"https://a..preview.example.com", false},
		{"https://evil.com/.preview.example.com", false},
		{"https://x:1@a.preview.example.com", false},
		{"http://pr-12.preview.example.com", false},
		{"https://app.example.com.evil.com", false},
		{"https://other.example.com", false},
		{"null", false},
		{"", false},
	} {
		w := serve(h, corsRequest("GET", tc.origin))
		if w.Code != 204 {
			t.Errorf("%q: status %d; the handler must run", tc.origin, w.Code)
		}
		got := w.Header().Get("Access-Control-Allow-Origin")
		if tc.allow != (got != "") || tc.allow && got != tc.origin {
			t.Errorf("%q: Access-Control-Allow-Origin %q", tc.origin, got)
		}
		if tc.allow && (w.Header().Get("Access-Control-Allow-Credentials") != "true" || w.Header().Get("Access-Control-Expose-Headers") != "ETag, Location") {
			t.Errorf("%q: headers %v", tc.origin, w.Header())
		}
		if v := w.Header().Values("Vary"); len(v) != 1 || v[0] != "Origin" {
			t.Errorf("%q: Vary %q", tc.origin, v)
		}
	}
}

func TestCORSKeepsVary(t *testing.T) {
	h := CORS(CORSConfig{AllowedOrigins: []string{"*"}})(ok)
	r := corsRequest("GET", "https://a.example")
	w := httptest.NewRecorder()
	w.Header().Set("Vary", "Accept-Encoding")
	h.ServeHTTP(w, r)
	if got := w.Header().Values("Vary"); strings.Join(got, ",") != "Accept-Encoding,Origin" {
		t.Errorf("Vary %q", got)
	}
	if got := w.Header().Get("Access-Control-Allow-Origin"); got != "*" {
		t.Errorf("Access-Control-Allow-Origin %q", got)
	}
	if got := w.Header().Get("Access-Control-Allow-Credentials"); got != "" {
		t.Errorf("credentials %q", got)
	}
	// The shared value must not change when a later response appends.
	w = serve(h, r)
	w.Header().Add("Vary", "Cookie")
	if varyOrigin[0] != "Origin" || len(varyOrigin) != 1 {
		t.Fatal("shared Vary value changed")
	}
}

func TestCORSMultipleOrigins(t *testing.T) {
	h := CORS(CORSConfig{AllowedOrigins: []string{"*"}})(ok)
	r := corsRequest("GET", "https://a.example", "Origin", "https://b.example")
	if got := serve(h, r).Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Errorf("two Origin values admitted: %q", got)
	}
}

func TestCORSPreflight(t *testing.T) {
	var reached bool
	next := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true })
	h := CORS(CORSConfig{
		AllowedOrigins:   []string{"https://app.example.com"},
		AllowedMethods:   []string{"GET", "PUT", "DELETE"},
		AllowedHeaders:   []string{"Content-Type", "Authorization", "X-Request-ID"},
		AllowCredentials: true,
		MaxAge:           10*time.Minute + 500*time.Millisecond,
	})(next)
	w := serve(h, preflight("https://app.example.com", "PUT", "Access-Control-Request-Headers", "authorization, content-type,X-Request-Id"))
	if w.Code != 204 || reached {
		t.Fatalf("status %d, reached %v", w.Code, reached)
	}
	want := map[string]string{
		"Access-Control-Allow-Origin":      "https://app.example.com",
		"Access-Control-Allow-Credentials": "true",
		"Access-Control-Allow-Methods":     "GET, PUT, DELETE",
		"Access-Control-Allow-Headers":     "authorization, content-type,X-Request-Id",
		"Access-Control-Max-Age":           "600",
		"Vary":                             "Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
	}
	for key, value := range want {
		if got := w.Header().Get(key); got != value {
			t.Errorf("%s: %q, want %q", key, got, value)
		}
	}
	if got := w.Header().Get("Access-Control-Expose-Headers"); got != "" {
		t.Errorf("preflight exposes %q", got)
	}

	for name, r := range map[string]*http.Request{
		"origin":  preflight("https://evil.example", "GET"),
		"method":  preflight("https://app.example.com", "PATCH"),
		"header":  preflight("https://app.example.com", "GET", "Access-Control-Request-Headers", "content-type, x-secret"),
		"methods": preflight("https://app.example.com", "GET", "Access-Control-Request-Method", "PUT"),
	} {
		reached = false
		w := serve(h, r)
		if w.Code != 403 || reached || w.Header().Get("Access-Control-Allow-Origin") != "" {
			t.Errorf("%s: status %d, reached %v, headers %v", name, w.Code, reached, w.Header())
		}
	}

	// OPTIONS without Access-Control-Request-Method is an ordinary request.
	reached = false
	w = serve(h, corsRequest("OPTIONS", "https://app.example.com"))
	if !reached || w.Header().Get("Access-Control-Allow-Origin") != "https://app.example.com" {
		t.Errorf("plain OPTIONS: reached %v, headers %v", reached, w.Header())
	}
}

func TestCORSDefaultsAndWildcards(t *testing.T) {
	h := CORS(CORSConfig{AllowedOrigins: []string{"https://app.example.com"}})(ok)
	w := serve(h, preflight("https://app.example.com", "POST", "Access-Control-Request-Headers", "Content-Type"))
	if w.Code != 204 || w.Header().Get("Access-Control-Allow-Methods") != "GET, HEAD, POST" || w.Header().Get("Access-Control-Max-Age") != "" {
		t.Errorf("defaults: %d %v", w.Code, w.Header())
	}
	if w := serve(h, preflight("https://app.example.com", "POST", "Access-Control-Request-Headers", "authorization")); w.Code != 403 {
		t.Errorf("Authorization admitted by default: %d", w.Code)
	}

	any := CORS(CORSConfig{AllowedOrigins: []string{"*"}, AllowedMethods: []string{"*"}, AllowedHeaders: []string{"*"}})(ok)
	w = serve(any, preflight("https://x.example", "PATCH", "Access-Control-Request-Headers", "x-anything"))
	if w.Code != 204 || w.Header().Get("Access-Control-Allow-Methods") != "PATCH" ||
		w.Header().Get("Access-Control-Allow-Headers") != "x-anything" || w.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Errorf("wildcards: %d %v", w.Code, w.Header())
	}
	w = serve(any, preflight("https://x.example", "GET"))
	if w.Code != 204 || w.Header().Get("Access-Control-Allow-Headers") != "" {
		t.Errorf("no requested headers: %d %v", w.Code, w.Header())
	}
}

func TestCORSAllowOrigin(t *testing.T) {
	var asked []string
	h := CORS(CORSConfig{
		AllowedOrigins: []string{"https://app.example.com"},
		AllowOrigin: func(r *http.Request, origin string) bool {
			asked = append(asked, origin)
			return origin == "https://tenant.example.net" && r.URL.Path == "/v1/orders"
		},
	})(ok)
	for origin, want := range map[string]string{
		"https://app.example.com":    "https://app.example.com",
		"https://tenant.example.net": "https://tenant.example.net",
		"https://other.example.net":  "",
	} {
		if got := serve(h, corsRequest("GET", origin)).Header().Get("Access-Control-Allow-Origin"); got != want {
			t.Errorf("%s: %q, want %q", origin, got, want)
		}
	}
	if len(asked) != 2 {
		t.Errorf("AllowOrigin asked for %q", asked)
	}
}

func TestCORSConfigValidate(t *testing.T) {
	for _, cfg := range []CORSConfig{
		{},
		{AllowedOrigins: []string{"*"}},
		{AllowedOrigins: []string{"null", "https://a.example:8443", "https://*.example.com"}, AllowCredentials: true},
		{AllowedMethods: []string{"*", "PURGE"}, AllowedHeaders: []string{"*"}, ExposedHeaders: []string{"X-Total"}, MaxAge: time.Hour},
	} {
		if err := cfg.Validate(); err != nil {
			t.Errorf("%+v: %v", cfg, err)
		}
	}
	for _, cfg := range []CORSConfig{
		{AllowedOrigins: []string{"*"}, AllowCredentials: true},
		{AllowedOrigins: []string{"app.example.com"}},
		{AllowedOrigins: []string{"://app.example.com"}},
		{AllowedOrigins: []string{"https://"}},
		{AllowedOrigins: []string{"https://app.example.com/"}},
		{AllowedOrigins: []string{"https://*.*.example.com"}},
		{AllowedOrigins: []string{"https://app*.example.com"}},
		{AllowedMethods: []string{"GET POST"}},
		{AllowedHeaders: []string{""}},
		{ExposedHeaders: []string{"X:Y"}},
		{MaxAge: -time.Second},
	} {
		if err := cfg.Validate(); err == nil {
			t.Errorf("%+v: no error", cfg)
		}
	}
	defer func() {
		if p := recover(); p == nil || !strings.Contains(p.(string), "invalid CORS config") {
			t.Errorf("panic %v", p)
		}
	}()
	CORS(CORSConfig{MaxAge: -1})
}
