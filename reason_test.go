package trans

import (
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"strings"
	"testing"

	"github.com/luminyra/errs"
	"github.com/luminyra/veto"
)

func TestInvalidReasonPanics(t *testing.T) {
	for _, tc := range []struct{ domain, name string }{
		{"orders.example.com/private", "ORDER_NOT_FOUND"},
		{"localhost", "ORDER_NOT_FOUND"},
		{"orders.example.com.", "ORDER_NOT_FOUND"},
		{"Orders.example.com", "ORDER_NOT_FOUND"},
		{"orders.example.com", "order-not-found"},
		{"orders.example.com", "OrderNotFound"},
		{"orders.example.com", strings.Repeat("A", 64)},
		{strings.Repeat("a.", 127) + "com", "ORDER_NOT_FOUND"},
	} {
		func() {
			defer func() {
				if p := recover(); p == nil || !strings.Contains(fmt.Sprint(p), "trans: invalid reason") {
					t.Errorf("Reason(%q, %q) panic = %v", tc.domain, tc.name, p)
				}
			}()
			Reason(tc.domain, tc.name)
		}()
	}
}

func TestDomainError(t *testing.T) {
	const orders Domain = "orders.example.com"
	err := orders.Error(NotFound, "ORDER_NOT_FOUND", "Order not found.")
	p := Public(err)
	if p.Code != NotFound || p.Status != 404 || p.Message != "Order not found." || p.Domain != "orders.example.com" || p.Reason != "ORDER_NOT_FOUND" {
		t.Fatalf("problem %+v", p)
	}
	if err.Error() != "Order not found." {
		t.Fatalf("Error() = %q", err.Error())
	}
	if e, _ := errs.From(err); !e.Time().IsZero() {
		t.Error("a declared error must be a sentinel without a time or stack trace")
	}
	defer func() {
		if recover() == nil {
			t.Error("an invalid reason did not panic")
		}
	}()
	orders.Error(NotFound, "order-not-found", "x")
}

func TestMapCodes(t *testing.T) {
	const orders Domain = "orders.example.com"
	codes := map[string]Code{"ORDER_NOT_FOUND": NotFound, "ORDER_INVALID": InvalidArgument, "ORDER_CANCELED": Canceled}
	toPublic := orders.MapCodes(codes)
	clear(codes) // the function keeps a copy

	secret := "pq: relation orders_v2 at 10.0.0.7"
	code := func(code string, attrs ...slog.Attr) error {
		return errs.Wrap(errors.New(secret), "load", append(attrs, errs.Code.Attr(code))...)
	}
	for name, tc := range map[string]struct {
		err  error
		want Problem
	}{
		"public message": {code("ORDER_NOT_FOUND", errs.Public.Attr("No such order.")),
			Problem{Status: 404, Code: NotFound, Message: "No such order.", Reason: "ORDER_NOT_FOUND"}},
		"no public message": {code("ORDER_NOT_FOUND"),
			Problem{Status: 404, Code: NotFound, Message: "Not Found", Reason: "ORDER_NOT_FOUND"}},
		"empty public message": {code("ORDER_NOT_FOUND", errs.Public.Attr("")),
			Problem{Status: 404, Code: NotFound, Message: "Not Found", Reason: "ORDER_NOT_FOUND"}},
		"a code without an HTTP text": {code("ORDER_CANCELED"),
			Problem{Status: 499, Code: Canceled, Message: "Canceled", Reason: "ORDER_CANCELED"}},
		"outermost code and message": {errs.Wrap(code("ORDER_NOT_FOUND", errs.Public.Attr("No such order.")), "check", errs.Code.Attr("ORDER_INVALID"), errs.Public.Attr("Bad order.")),
			Problem{Status: 400, Code: InvalidArgument, Message: "Bad order.", Reason: "ORDER_INVALID"}},
		"status and violations inside": {errs.Wrap(veto.Field("id", "", veto.Required), secret, Status(Unavailable), errs.Code.Attr("ORDER_INVALID"), errs.Public.Attr("Bad order.")),
			Problem{Status: 400, Code: InvalidArgument, Message: "Bad order.", Reason: "ORDER_INVALID"}},
		"problem inside": {errs.Wrap(problemError{}, secret, errs.Code.Attr("ORDER_NOT_FOUND"), errs.Public.Attr("No such order.")),
			Problem{Status: 404, Code: NotFound, Message: "No such order.", Reason: "ORDER_NOT_FOUND"}},
	} {
		t.Run(name, func(t *testing.T) {
			got := toPublic(tc.err)
			tc.want.Domain = string(orders)
			if p := Public(got); !reflect.DeepEqual(*p, tc.want) {
				t.Errorf("problem %+v, want %+v", *p, tc.want)
			}
			if !strings.Contains(got.Error(), tc.err.Error()) {
				t.Errorf("Error() = %q lost the text of the original for logs", got.Error())
			}
		})
	}

	for _, err := range []error{nil, errors.New(secret), code("OTHER"), orders.Error(NotFound, "ORDER_NOT_FOUND", "No such order.")} {
		if got := toPublic(err); got != err {
			t.Errorf("toPublic(%v) = %v, want it unchanged", err, got)
		}
	}
}

// problemError is an error whose public form comes from a service it called.
type problemError struct{}

func (problemError) Error() string { return "upstream" }
func (problemError) Problem() *Problem {
	return &Problem{Status: 503, Code: Unavailable, Message: "upstream says no"}
}

func TestMapCodesKeepsParams(t *testing.T) {
	toPublic := Domain("orders.example.com").MapCodes(map[string]Code{"ORDER_NOT_FOUND": NotFound})
	err := toPublic(errs.New("no rows", errs.Code.Attr("ORDER_NOT_FOUND"), errs.Public.Attr("No such order."), Params("id", "42")))
	if params, _ := paramsKey.Outer(err); params["id"] != "42" {
		t.Errorf("params = %v", params)
	}
}

func TestMapCodesPanics(t *testing.T) {
	for name, call := range map[string]func(){
		"reason":       func() { Domain("orders.example.com").MapCodes(map[string]Code{"not-a-reason": NotFound}) },
		"domain":       func() { Domain("orders").MapCodes(map[string]Code{"ORDER_NOT_FOUND": NotFound}) },
		"OK":           func() { Domain("orders.example.com").MapCodes(map[string]Code{"ORDER_NOT_FOUND": OK}) },
		"unknown code": func() { Domain("orders.example.com").MapCodes(map[string]Code{"ORDER_NOT_FOUND": 99}) },
	} {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Error("no panic")
				}
			}()
			call()
		})
	}
}
