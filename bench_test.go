package trans

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/luminyra/resil"
)

// benchWriter is a ResponseWriter that reuses its header map, so that a
// benchmark measures the middleware rather than the recorder.
type benchWriter struct{ header http.Header }

func (w *benchWriter) Header() http.Header         { return w.header }
func (w *benchWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *benchWriter) WriteHeader(int)             {}

func benchHandler(b *testing.B, h http.Handler, r *http.Request) {
	w := &benchWriter{header: http.Header{}}
	for b.Loop() {
		clear(w.header)
		h.ServeHTTP(w, r)
	}
}

func BenchmarkMiddleware(b *testing.B) {
	r := httptest.NewRequest("GET", "/v1/orders", nil)
	r.RemoteAddr = "192.0.2.1:4242"
	b.Run("Limit", func(b *testing.B) {
		benchHandler(b, Limit(mustLimiter(b, resil.LimiterConfig{Rate: 1e9}))(ok), r)
	})
	b.Run("LimitKeyed", func(b *testing.B) {
		l, _ := resil.NewKeyedLimiter(resil.LimiterConfig{Rate: 1e9}, 1024)
		benchHandler(b, LimitKeyed(l, nil)(ok), r)
	})
	b.Run("Bulkhead", func(b *testing.B) {
		bulkhead, _ := resil.NewBulkhead(resil.BulkheadConfig{MaxConcurrent: 1})
		benchHandler(b, Bulkhead(bulkhead)(ok), r)
	})
	b.Run("Timeout", func(b *testing.B) {
		benchHandler(b, Timeout(time.Minute)(ok), r)
	})
	cors := CORS(CORSConfig{
		AllowedOrigins: []string{"https://app.example.com", "https://*.preview.example.com"},
		AllowedMethods: []string{"GET", "POST", "PUT", "DELETE"},
		AllowedHeaders: []string{"Content-Type", "Authorization"},
		ExposedHeaders: []string{"ETag"}, AllowCredentials: true, MaxAge: time.Hour,
	})(ok)
	b.Run("CORS/request", func(b *testing.B) {
		benchHandler(b, cors, corsRequest("GET", "https://pr-7.preview.example.com"))
	})
	b.Run("CORS/preflight", func(b *testing.B) {
		benchHandler(b, cors, preflight("https://app.example.com", "PUT", "Access-Control-Request-Headers", "authorization,content-type"))
	})
}

// okTransport answers every round trip with a reused 200 response.
type okTransport struct {
	resp http.Response
	body io.ReadCloser
}

func (t *okTransport) RoundTrip(*http.Request) (*http.Response, error) {
	t.resp.Body = t.body // a middleware may have wrapped it
	return &t.resp, nil
}

func BenchmarkClientMiddleware(b *testing.B) {
	base := &okTransport{resp: http.Response{StatusCode: 200, Header: http.Header{}}, body: http.NoBody}
	req := httptest.NewRequest("GET", "http://inventory.internal/v1/items/1", nil)
	for _, bench := range []struct {
		name string
		m    ClientMiddleware
	}{
		{"ClientTimeout", ClientTimeout(time.Minute)},
		{"ClientRetry", ClientRetry(resil.Retry{})},
		{"ClientBreaker", ClientBreaker(resil.BreakerConfig{})},
	} {
		b.Run(bench.name, func(b *testing.B) {
			rt := bench.m(base)
			for b.Loop() {
				resp, err := rt.RoundTrip(req)
				if err != nil {
					b.Fatal(err)
				}
				resp.Body.Close()
			}
		})
	}
}
