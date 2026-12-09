package rest

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
)

func TestGatewayChain(t *testing.T) {
	l, _ := resil.NewLimiter(resil.LimiterConfig{Rate: 1, Per: time.Hour, Burst: 3})
	var log bytes.Buffer
	unary, streams := mw.ServerChain(mw.Recover(slog.New(slog.NewJSONHandler(&log, nil))), mw.Limit(l), mw.Authenticate(func(ctx context.Context, value string) (context.Context, error) {
		if value != "Bearer valid" {
			return nil, errors.New("invalid credential")
		}
		return ctx, nil
	}))
	// The standard health service is public. Exercise authentication with an
	// ordinary application method.
	gateway := localEchoHTTP(t, Options{RPC: rpc.Options{UnaryInterceptors: unary, StreamInterceptors: streams}})
	ts := httptest.NewServer(gateway)
	defer ts.Close()
	for _, tc := range []struct {
		value, path string
		want        int
	}{
		{"", "orders", 401}, {"Bearer valid", "orders", 200}, {"Bearer valid", "panic", 500}, {"Bearer valid", "orders", 429},
	} {
		req, err := http.NewRequestWithContext(t.Context(), "GET", ts.URL+"/echo/"+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", tc.value)
		resp, err := ts.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("%s: %d", tc.path, resp.StatusCode)
		}
	}
	if !strings.Contains(log.String(), "handler bug") {
		t.Fatal("panic was not recorded")
	}
}
