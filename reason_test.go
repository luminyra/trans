package trans

import (
	"fmt"
	"strings"
	"testing"

	"github.com/luminyra/errs"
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
