package trans

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/luminyra/errs"
	"github.com/luminyra/veto"
)

type suppliedProblem struct{ p *Problem }

func (e suppliedProblem) Error() string { return "private" }
func (e suppliedProblem) Problem() *Problem {
	if e.p == nil {
		return nil
	}
	p := *e.p
	return &p
}

func TestPublic(t *testing.T) {
	const domain, reason = "orders.example.com", "ORDER_NOT_FOUND"
	if Public(nil) != nil {
		t.Fatal("nil must have no problem")
	}
	business := Reason(domain, reason)
	for _, tc := range []struct {
		name    string
		err     error
		status  int
		code    Code
		message string
	}{
		{"problem provider", suppliedProblem{&Problem{Status: 404, Code: NotFound, Message: "order gone"}}, 404, NotFound, "order gone"},
		{"max bytes", &http.MaxBytesError{Limit: 1}, 413, ResourceExhausted, "Request Entity Too Large"},
		{"canceled", context.Canceled, 499, Canceled, "context canceled"},
		{"deadline", context.DeadlineExceeded, 504, DeadlineExceeded, "context deadline exceeded"},
		{"status", errs.New("private", Status(NotFound), errs.Public.Attr("missing")), 404, NotFound, "missing"},
		{"no status", errors.New("private"), 500, Internal, "Internal Server Error"},
		{"invalid code", errs.New("private", Status(Code(99))), 500, Internal, "Internal Server Error"},
		{"code OK", errs.New("private", Status(OK)), 500, Internal, "Internal Server Error"},
		{"coded canceled", errs.New("private", Status(Canceled)), 499, Canceled, "Canceled"},
		{"invalid HTTP status", requestStatus(200), 500, Internal, "Internal Server Error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := errs.Wrap(tc.err, "private wrapper", business)
			p := Public(err)
			if p.Status != tc.status || p.Code != tc.code || p.Message != tc.message ||
				p.Domain != domain || p.Reason != reason || p.Type() != "https://orders.example.com/problems/order-not-found" {
				t.Fatalf("Public = %+v", p)
			}
		})
	}
	// A provider that returns nil or an unwritable status still fails.
	for _, tc := range []struct {
		name   string
		p      *Problem
		status int
		code   Code
	}{
		{"nil", nil, 500, Internal},
		{"no status", &Problem{Code: NotFound, Message: "order gone"}, 404, NotFound},
		{"status above 999", &Problem{Status: 1000, Code: Aborted}, 409, Aborted},
		{"no status or code", &Problem{Message: "order gone"}, 500, Internal},
		{"invalid code", &Problem{Status: -1, Code: Code(99)}, 500, Internal},
	} {
		if p := Public(suppliedProblem{tc.p}); p == nil || p.Status != tc.status || p.Code != tc.code {
			t.Errorf("%s provider: Public = %+v", tc.name, p)
		}
	}
	w := httptest.NewRecorder()
	WriteError(w, nil, suppliedProblem{})
	if w.Code != 500 {
		t.Fatalf("nil provider response = %d", w.Code)
	}
	for _, tc := range []struct {
		status int
		code   Code
	}{
		{400, InvalidArgument}, {401, Unauthenticated}, {403, PermissionDenied},
		{404, NotFound}, {405, Unimplemented}, {409, Aborted}, {413, ResourceExhausted},
		{415, InvalidArgument}, {418, InvalidArgument}, {429, ResourceExhausted},
		{501, Unimplemented}, {502, Internal}, {503, Unavailable}, {504, DeadlineExceeded},
	} {
		err := errs.Wrap(requestStatus(tc.status), "private wrapper", business)
		if p := Public(err); p.Status != tc.status || p.Code != tc.code || p.Message != http.StatusText(tc.status) || p.Reason != reason {
			t.Errorf("Public(%d) = %+v", tc.status, p)
		}
	}
	invalid := errs.New("error", reasonKey.Attr(errorReason{Domain: "localhost", Name: reason}))
	if p := Public(invalid); p.Domain != "" || p.Reason != "" || p.Type() != "" {
		t.Fatalf("invalid reason was included: %+v", p)
	}
}

func TestWriteError(t *testing.T) {
	w := httptest.NewRecorder()
	w.Header().Set("Content-Length", "0")
	WriteError(w, nil, nil)
	if w.Body.Len() != 0 || w.Header().Get("Content-Length") != "0" {
		t.Fatal("nil error changed the response")
	}
	WriteError(w, nil, fmt.Errorf("private: %w", context.Canceled))
	want := `{"title":"Client Closed Request","status":499,"detail":"context canceled","code":"CANCELLED"}` + "\n"
	if w.Code != 499 || w.Body.String() != want ||
		w.Header().Get("Content-Type") != "application/problem+json" ||
		w.Header().Get("X-Content-Type-Options") != "nosniff" || w.Header().Get("Content-Length") != "" {
		t.Fatalf("%d %v %q", w.Code, w.Header(), w.Body)
	}

	w = httptest.NewRecorder()
	for key, value := range map[string]string{"Content-Encoding": "gzip", "Etag": `"v1"`, "Last-Modified": "Mon, 07 Dec 2026 00:00:00 GMT", "Cache-Control": "public, max-age=3600", "Vary": "Accept"} {
		w.Header().Set(key, value)
	}
	WriteError(w, nil, errs.New("private", Status(NotFound)))
	if h := w.Header(); w.Code != 404 || h.Get("Content-Encoding") != "" || h.Get("Etag") != "" ||
		h.Get("Last-Modified") != "" || h.Get("Cache-Control") != "" || h.Get("Vary") != "Accept" {
		t.Fatalf("success headers kept: %d %v", w.Code, h)
	}

	bad := suppliedProblem{&Problem{Status: 400, Code: InvalidArgument, Details: []jsontext.Value{[]byte("{")}}}
	w = httptest.NewRecorder()
	WriteError(w, nil, bad)
	if w.Code != 500 || !strings.Contains(w.Body.String(), `"code":"INTERNAL"`) {
		t.Fatalf("bad detail response = %d %q", w.Code, w.Body)
	}
}

func TestPublicExplicitStatus(t *testing.T) {
	validation := veto.Field("email", "ada@", veto.Email)
	deadline, cancel := context.WithTimeout(context.Background(), 0)
	defer cancel()
	<-deadline.Done()
	for _, tc := range []struct {
		name    string
		err     error
		status  int
		code    Code
		message string
		details int
	}{
		{"context error", errs.Wrap(deadline.Err(), "query", Status(Unavailable)), 503, Unavailable, "Service Unavailable", 0},
		{"canceled with public message", errs.Wrap(context.Canceled, "query", Status(Unavailable), errs.Public.Attr("try again")), 503, Unavailable, "try again", 0},
		{"validation", errs.Wrap(validation, "import row", Status(Internal)), 500, Internal, "Internal Server Error", 0},
		{"agreeing validation", errs.Wrap(validation, "import row", Status(InvalidArgument), errs.Public.Attr("bad row")), 400, InvalidArgument, validation.Error(), 1},
		{"HTTP status", errs.Wrap(requestStatus(404), "proxy", Status(Unavailable)), 503, Unavailable, "Service Unavailable", 0},
		{"max bytes", errs.Wrap(&http.MaxBytesError{Limit: 1}, "read", Status(InvalidArgument)), 400, InvalidArgument, "Bad Request", 0},
		{"invalid status keeps inference", errs.Wrap(context.Canceled, "query", Status(Code(99))), 499, Canceled, "context canceled", 0},
		{"OK keeps inference", errs.Wrap(validation, "import row", Status(OK)), 400, InvalidArgument, validation.Error(), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := Public(errs.Wrap(tc.err, "outer wrapper without status"))
			if p.Status != tc.status || p.Code != tc.code || p.Message != tc.message || len(p.Details) != tc.details {
				t.Fatalf("Public = %+v", p)
			}
		})
	}
}

func TestPublicOutermostWins(t *testing.T) {
	inner := errs.New("no rows", Status(NotFound), errs.Public.Attr("order not found"), Reason("orders.example.com", "ORDER_NOT_FOUND"))
	outer := errs.Wrap(fmt.Errorf("repo: %w", inner), "reserve",
		Status(FailedPrecondition), errs.Public.Attr("order is closed"), Reason("orders.example.com", "ORDER_CLOSED"))
	if p := Public(outer); p.Status != 400 || p.Code != FailedPrecondition || p.Message != "order is closed" || p.Reason != "ORDER_CLOSED" {
		t.Fatalf("Public = %+v", p)
	}
	// Each attribute is read on its own: an outer status alone keeps the
	// inner message.
	statusOnly := errs.Wrap(inner, "reserve", Status(Unavailable))
	if p := Public(statusOnly); p.Code != Unavailable || p.Message != "order not found" || p.Reason != "ORDER_NOT_FOUND" {
		t.Fatalf("Public = %+v", p)
	}
	// A Problem method still takes precedence over an outer status.
	provider := suppliedProblem{&Problem{Status: 409, Code: Aborted, Message: "explicit problem"}}
	if p := Public(errs.Wrap(provider, "reserve", Status(Internal))); p.Code != Aborted || p.Message != "explicit problem" {
		t.Fatalf("Public = %+v", p)
	}
	// A validation error keeps the outermost reason.
	validation := errs.Wrap(errs.Wrap(veto.Field("email", "", veto.Required), "inner", Reason("orders.example.com", "INNER")),
		"outer", Reason("orders.example.com", "OUTER"))
	if p := Public(validation); p.Code != InvalidArgument || p.Reason != "OUTER" {
		t.Fatalf("Public = %+v", p)
	}
}

func TestProblemErrorStatus(t *testing.T) {
	for _, code := range []int{101, 200, 399, 600, 999} {
		if got := Public(suppliedProblem{&Problem{Status: code, Code: NotFound}}); got.Status != 404 {
			t.Errorf("status %d: %+v", code, got)
		}
	}
}
