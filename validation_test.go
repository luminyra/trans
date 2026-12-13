package trans

import (
	"encoding/json/v2"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/luminyra/errs"
	"github.com/luminyra/veto"
)

func TestPublicValidation(t *testing.T) {
	const domain, reason = "accounts.example.com", "INVALID_SIGNUP"
	err := veto.All(
		veto.Field("name", "", veto.Required),
		veto.Field("email", "ada@", veto.Email),
		veto.Fail("SIGNUP", "contains \"quotes\"\nand a line break"),
	)
	p := Public(errs.Wrap(errors.Join(&http.MaxBytesError{Limit: 1}, err), "private", Reason(domain, reason)))
	if p.Status != 400 || p.Code != InvalidArgument || p.Message != err.Error() ||
		p.Type() != "https://accounts.example.com/problems/invalid-signup" || len(p.Details) != 2 {
		t.Fatalf("problem = %+v", p)
	}
	want := []string{
		`{"@type":"type.googleapis.com/google.rpc.BadRequest","fieldViolations":[{"field":"name","description":"is required","reason":"REQUIRED"},{"field":"email","description":"must be an email address","reason":"EMAIL"},{"description":"contains \"quotes\"\nand a line break","reason":"SIGNUP"}]}`,
		`{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"INVALID_SIGNUP","domain":"accounts.example.com"}`,
	}
	for i, detail := range p.Details {
		var got, expected any
		if json.Unmarshal(detail, &got) != nil || json.Unmarshal([]byte(want[i]), &expected) != nil || !reflect.DeepEqual(got, expected) {
			t.Fatalf("detail %d = %s, want %s", i, detail, want[i])
		}
	}
	provider := suppliedProblem{&Problem{Status: 409, Code: Aborted, Message: "explicit problem"}}
	if p := Public(errors.Join(err, provider)); p.Status != 409 || p.Message != "explicit problem" {
		t.Fatalf("custom problem lost precedence: %+v", p)
	}
	invalid := &veto.Error{Violations: []veto.Violation{{Reason: "EMAIL", Message: "\xff"}}}
	if p := Public(invalid); p.Status != 500 || p.Code != Internal {
		t.Fatalf("invalid UTF-8 problem = %+v", p)
	}
}

type validatedJSON struct {
	Name        string `json:"name"`
	Email       string `json:"email"`
	validateErr error
	calls       int
}

func (v *validatedJSON) Validate() error {
	v.calls++
	if v.validateErr != nil {
		return v.validateErr
	}
	return veto.All(veto.Field("name", v.Name, veto.Required), veto.Field("email", v.Email, veto.Email))
}

func TestReadJSONValidation(t *testing.T) {
	ordinary := errors.New("private storage error")
	coded := errs.New("private", Status(FailedPrecondition), errs.Public.Attr("signups are closed"))
	supplied := suppliedProblem{&Problem{Status: 409, Code: Aborted, Message: "try again"}}
	for _, tc := range []struct {
		name, body    string
		forced        error
		calls, status int
	}{
		{"valid", `{"name":"Ada","email":"ada@example.com"}`, nil, 1, 204},
		{"validation", `{"name":"","email":"ada@"}`, nil, 1, 400},
		{"ordinary", `{"name":"Ada","email":"ada@example.com"}`, ordinary, 1, 400},
		{"explicit status", `{"name":"Ada","email":"ada@example.com"}`, coded, 1, 400},
		{"problem", `{"name":"Ada","email":"ada@example.com"}`, supplied, 1, 409},
		{"malformed", `{"name":`, nil, 0, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			dst := validatedJSON{validateErr: tc.forced}
			HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
				err := ReadJSON(r, &dst)
				switch {
				case tc.forced == ordinary:
					if !errors.Is(err, ordinary) || Public(err).Message != "request is invalid" {
						t.Fatalf("ordinary error = %v, %+v", err, Public(err))
					}
				case tc.forced != nil && err != tc.forced:
					t.Fatalf("ReadJSON changed a self-describing error: %v", err)
				}
				if err == nil {
					w.WriteHeader(http.StatusNoContent)
				}
				return err
			}).ServeHTTP(w, r)
			if w.Code != tc.status || dst.calls != tc.calls {
				t.Fatalf("code = %d, calls = %d, body = %s", w.Code, dst.calls, w.Body)
			}
			if tc.name == "validation" &&
				(!strings.Contains(w.Body.String(), `"fieldViolations":[{"field":"name","description":"is required","reason":"REQUIRED"}`) ||
					strings.Count(w.Body.String(), "google.rpc.BadRequest") != 1) {
				t.Fatalf("body = %s", w.Body)
			}
			if strings.Contains(w.Body.String(), ordinary.Error()) {
				t.Fatalf("ordinary error exposed: %s", w.Body)
			}
		})
	}
}
