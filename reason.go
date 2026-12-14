package trans

import (
	"fmt"
	"log/slog"
	"regexp"
	"slices"

	"github.com/luminyra/errs"
)

type errorReason struct {
	Domain string `json:"domain"`
	Name   string `json:"reason"`
}

const reasonKey errs.Key[errorReason] = "trans.reason"

var (
	reasonName   = regexp.MustCompile(`^[A-Z][A-Z0-9_]{1,61}[A-Z0-9]$`)
	reasonDomain = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)+$`)
)

// Reason creates a public business-reason attribute for errs.New or errs.Wrap.
// The domain must contain at least two lowercase DNS labels and have no trailing
// dot. The name is an UPPER_SNAKE_CASE identifier of 3 to 63 characters.
// The pair becomes gRPC ErrorInfo and identifies the HTTP problem type at
// https://<domain>/problems/<kebab-case-name>.
// Use [Status] separately for the canonical status.
//
// Reason panics if the pair is invalid, like regexp.MustCompile, so declare
// reasons as package-level variables where a typo fails at startup:
//
//	var errOrderNotFound = trans.Reason("orders.example.com", "ORDER_NOT_FOUND")
func Reason(domain, name string) slog.Attr {
	if !validReason(domain, name) {
		panic(fmt.Sprintf("trans: invalid reason %q in domain %q", name, domain))
	}
	return reasonKey.Attr(errorReason{Domain: domain, Name: name})
}

func validReason(domain, name string) bool {
	return len(domain) <= 253 && reasonDomain.MatchString(domain) && reasonName.MatchString(name)
}

// Domain is the domain of an API's business reasons, such as
// "orders.example.com". Its Error method declares the API's public errors
// in one line each:
//
//	const orders trans.Domain = "orders.example.com"
//
//	var errOrderNotFound = orders.Error(trans.NotFound, "ORDER_NOT_FOUND", "Order not found.")
type Domain string

// Error returns an errs error with the canonical code, the reason in d and
// the public message, which is also its Error text. params names the values
// that a translation of the reason may mention, which [Params] supplies where
// the error is returned; [Messages] reports them, so that a test can check the
// translations. Like [Reason], it
// panics if the domain or the reason is invalid, so declare the errors as
// package-level variables. Keep the message a fixed string: a client sees it.
//
// The error is made by errs.Sentinel, so it records no time or stack trace
// of the program's initialization; wrap it with errs.Wrap where it is
// returned to record where the failure happened.
func (d Domain) Error(code Code, reason, message string, params ...string) error {
	attrs := []slog.Attr{Status(code), errs.Public.Attr(message), Reason(string(d), reason)}
	if len(params) > 0 {
		attrs = append(attrs, paramNamesKey.Attr(slices.Clone(params)))
	}
	return errs.Sentinel(message, attrs...)
}
