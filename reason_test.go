package trans

import (
	"fmt"
	"strings"
	"testing"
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
