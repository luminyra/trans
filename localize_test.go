package trans_test

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
	"github.com/luminyra/veto"
)

// dictionary is a Translator for the language "zh": a message may name
// parameters as {name}, and one that stays is missing.
type dictionary map[string]string

func (d dictionary) Translate(language, key string, params map[string]any) (string, bool) {
	text, ok := d[key]
	if !ok || !strings.HasPrefix(language, "zh") {
		return "", false
	}
	for name, v := range params {
		text = strings.ReplaceAll(text, "{"+name+"}", fmt.Sprint(v))
	}
	return text, !strings.Contains(text, "{")
}

var zh = dictionary{
	"shop.example.com/ORDER_NOT_FOUND": "没有订单 {id}",
	"shop.example.com/SIGNUP_CLOSED":   "注册已关闭",
	"veto/REQUIRED":                    "为必填项",
	"veto/TOO_SHORT":                   "至少 {count} 个字符",
	"veto/OMITTED":                     "另有 {count} 个错误",
	"trans/NOT_FOUND":                  "不存在",
	"trans/INTERNAL":                   "服务器错误",
	"trans/CANCELLED":                  "已取消",
	"trans/DEADLINE_EXCEEDED":          "超时",
	"trans/UNAUTHENTICATED":            "请登录",
	"trans/HTTP_413":                   "内容过大",
	"trans/RESOURCE_EXHAUSTED":         "太频繁",
}

const shop trans.Domain = "shop.example.com"

var (
	errNoOrder = shop.Error(trans.NotFound, "ORDER_NOT_FOUND", "Order not found.")
	errUnknown = shop.Error(trans.Aborted, "NOT_TRANSLATED", "Try again.")
)

type httpError int

func (e httpError) Error() string   { return "http" }
func (e httpError) HTTPStatus() int { return int(e) }

func TestLocalizeError(t *testing.T) {
	invalid := veto.All(veto.Field("name", "", veto.Required), veto.Field("password", "a", veto.MinRunes(8)))
	for _, tc := range []struct {
		name    string
		err     error
		message string // "" when nothing translates
	}{
		{"reason with params", errs.Wrap(errNoOrder, "load", trans.Params("id", 7, 8, 9, "odd")), "没有订单 7"},
		{"reason without its param", errNoOrder, ""},
		{"unknown reason keeps a custom message", errUnknown, ""},
		{"validation", invalid, "name 为必填项; password 至少 8 个字符"},
		{"validation with a reason", errs.Wrap(invalid, "", trans.Reason("shop.example.com", "SIGNUP_CLOSED")), "注册已关闭"},
		{"validation with an unknown reason", errs.Wrap(invalid, "", trans.Reason("shop.example.com", "OTHER")), "name 为必填项; password 至少 8 个字符"},
		{"validation with a public message and status", errs.Wrap(invalid, "", trans.Status(trans.NotFound), errs.Public.Attr("no such user")), ""},
		{"rule without a translation", veto.Field("a", "x", veto.Email), ""},
		{"internal", errors.New("secret"), "服务器错误"},
		{"public message", errs.New("x", trans.Status(trans.NotFound), errs.Public.Attr("job 7 is gone")), ""},
		{"default message", errs.New("x", trans.Status(trans.NotFound)), "不存在"},
		{"code words", errs.New("x", trans.Status(trans.Unauthenticated), errs.Public.Attr("unauthenticated")), "请登录"},
		{"canceled", fmt.Errorf("x: %w", errCanceled), "已取消"},
		{"canceled status", errs.New("x", trans.Status(trans.Canceled)), "已取消"},
		{"deadline", errDeadline, "超时"},
		{"too large", &http.MaxBytesError{}, "内容过大"},
		{"rate limited", httpError(429), "太频繁"},
		{"status without a key", httpError(405), ""},
		{"status with another text", httpError(422), ""},
		{"other message for a status", &problemError{&trans.Problem{Status: 413, Code: trans.ResourceExhausted, Message: "custom"}}, ""},
		{"invalid code", &problemError{&trans.Problem{Status: 500, Code: 99, Message: "x"}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := trans.Public(tc.err)
			got := trans.LocalizeError(zh, "zh-CN", tc.err)
			after := trans.Public(got)
			if tc.message == "" {
				if after.Message != before.Message {
					t.Fatalf("translated to %q", after.Message)
				}
				return
			}
			if after.Message != tc.message {
				t.Fatalf("message %q, want %q", after.Message, tc.message)
			}
			if after.Status != before.Status || after.Code != before.Code || after.Domain != before.Domain ||
				after.Reason != before.Reason || len(after.Details) != len(before.Details) {
				t.Errorf("changed more than the message: %+v, %+v", before, after)
			}
			if !errors.Is(got, tc.err) || got.Error() != tc.err.Error() {
				t.Error("lost the original error")
			}
			// Once is enough.
			if again := trans.LocalizeError(dictionary{"trans/NOT_FOUND": "二次"}, "zh", got); again != got {
				t.Error("translated twice")
			}
		})
	}
	if trans.LocalizeError(zh, "zh", nil) != nil || trans.LocalizeError(nil, "zh", errDeadline) != errDeadline {
		t.Error("nil error or translator")
	}
	if got := trans.LocalizeError(zh, "en", errDeadline); got != errDeadline {
		t.Error("translated for another language", got)
	}
	if trans.LocalizeProblem(zh, "zh", nil, nil) != nil {
		t.Error("nil problem")
	}
}

func TestLocalizeViolations(t *testing.T) {
	invalid := veto.All(veto.Field("name", "", veto.Required), veto.Field("mail", "x", veto.Email))
	got := trans.LocalizeError(zh, "zh", invalid)
	localized, ok := errors.AsType[*veto.Error](got)
	if !ok || localized.Violations[0].Message != "为必填项" || localized.Violations[1].Message != "must be an email address" {
		t.Fatalf("violations %+v", localized)
	}
	original, _ := errors.AsType[*veto.Error](invalid)
	if original.Violations[0].Message != "is required" {
		t.Error("changed the original")
	}
	body := string(trans.Public(got).Details[0])
	for _, want := range []string{`"description":"为必填项"`, `"field":"name"`, `"reason":"REQUIRED"`, `"reason":"EMAIL"`} {
		if !strings.Contains(body, want) {
			t.Errorf("%s lacks %s", body, want)
		}
	}
	// The problem is a copy each time.
	trans.Public(got).Details[0] = nil
	if trans.Public(got).Details[0] == nil {
		t.Error("shared details")
	}
	// An error with a reason translation but no translated violation keeps
	// the validation error reachable.
	only := trans.LocalizeError(zh, "zh", errs.Wrap(veto.Field("a", "x", veto.Email), "", trans.Reason("shop.example.com", "SIGNUP_CLOSED")))
	if v, ok := errors.AsType[*veto.Error](only); !ok || v.Violations[0].Message != "must be an email address" {
		t.Error("validation error lost")
	}

	var many []error
	for i := range 102 {
		many = append(many, veto.Field("f"+strconv.Itoa(i), "", veto.Required))
	}
	message := trans.Public(trans.LocalizeError(zh, "zh", veto.All(many...))).Message
	if !strings.HasSuffix(message, "为必填项; 另有 2 个错误") {
		t.Error(message)
	}
	without := dictionary{"veto/REQUIRED": "为必填项"}
	message = trans.Public(trans.LocalizeError(without, "zh", veto.All(many...))).Message
	if !strings.HasSuffix(message, "and 2 more") {
		t.Error(message)
	}
	// A violation without a reason is left alone.
	bare := &veto.Error{Violations: []veto.Violation{{Message: "no"}}}
	if trans.LocalizeError(zh, "zh", bare) != error(bare) {
		t.Error("translated a violation without a reason")
	}
}

func TestLocalizeMiddleware(t *testing.T) {
	handler := trans.HandlerFunc(func(w http.ResponseWriter, r *http.Request) error {
		var req struct {
			Name string `json:"name"`
		}
		if err := trans.ReadJSON(r, &req); err != nil {
			return err
		}
		return veto.Field("name", req.Name, veto.Required)
	})
	h := trans.Chain(handler, trans.Localize(zh))
	do := func(h http.Handler, language string) (string, http.Header) {
		r := httptest.NewRequest("POST", "/", strings.NewReader(`{}`))
		r.Header.Set("Content-Type", "application/json")
		if language != "" {
			r.Header.Set("Accept-Language", language)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		var body struct {
			Detail string `json:"detail"`
		}
		data, _ := io.ReadAll(w.Body)
		if err := json.Unmarshal(data, &body); err != nil {
			t.Fatal(err)
		}
		return body.Detail, w.Header()
	}
	if got, header := do(h, "zh-CN,en;q=0.5"); got != "name 为必填项" || header.Get("Vary") != "Accept-Language" {
		t.Error(got, header)
	}
	if got, _ := do(h, ""); got != "name is required" {
		t.Error(got)
	}
	if got, header := do(trans.Chain(handler, trans.Localize(nil)), "zh"); got != "name is required" || header.Get("Vary") != "" {
		t.Error(got, header)
	}
	p := &trans.Problem{Message: "x"}
	if trans.LocalizeRequest(nil, p, nil) != p || trans.LocalizeRequest(httptest.NewRequest("GET", "/", nil), p, nil) != p {
		t.Error("localized without a translator")
	}
}

var (
	errCanceled = context.Canceled
	errDeadline = context.DeadlineExceeded
)

type problemError struct{ p *trans.Problem }

func (e *problemError) Error() string           { return "problem" }
func (e *problemError) Problem() *trans.Problem { return e.p }
