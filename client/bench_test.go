package client

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/luminyra/resil"
)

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
		m    Middleware
	}{
		{"Timeout", Timeout(time.Minute)},
		{"Retry", Retry(resil.Retry{})},
		{"Breaker", Breaker(resil.BreakerConfig{})},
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
