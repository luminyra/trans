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
	if Public(suppliedProblem{}) != nil {
		t.Fatal("provider returned nil")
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

	bad := suppliedProblem{&Problem{Status: 400, Code: InvalidArgument, Details: []jsontext.Value{[]byte("{")}}}
	w = httptest.NewRecorder()
	WriteError(w, nil, bad)
	if w.Code != 500 || !strings.Contains(w.Body.String(), `"code":"INTERNAL"`) {
		t.Fatalf("bad detail response = %d %q", w.Code, w.Body)
	}
}
