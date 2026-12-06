package trans

import (
	"fmt"
	"log/slog"
	"regexp"
	"strings"

	"github.com/luminyra/errs"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/status"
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
// Use [Status] separately for the canonical gRPC status.
//
// Reason panics if the pair is invalid, like regexp.MustCompile, so declare
// reasons as package-level variables where a typo fails at startup:
//
//	var errEntryNotFound = trans.Reason("journal.example.com", "ENTRY_NOT_FOUND")
func Reason(domain, name string) slog.Attr {
	if !validReason(domain, name) {
		panic(fmt.Sprintf("trans: invalid reason %q in domain %q", name, domain))
	}
	return reasonKey.Attr(errorReason{Domain: domain, Name: name})
}

func validReason(domain, name string) bool {
	return len(domain) <= 253 && reasonDomain.MatchString(domain) && reasonName.MatchString(name)
}

func statusWithReason(st *status.Status, err error) *status.Status {
	reason, ok := reasonKey.From(err)
	if !ok {
		return st
	}

	info := &errdetails.ErrorInfo{Domain: reason.Domain, Reason: reason.Name}
	for _, detail := range st.Proto().GetDetails() {
		if detail.MessageIs(info) {
			return st
		}
	}
	if enriched, err := st.WithDetails(info); err == nil {
		return enriched
	}
	return st
}

func reasonType(info *errdetails.ErrorInfo) string {
	if !validReason(info.Domain, info.Reason) {
		return ""
	}
	return "https://" + info.Domain + "/problems/" + strings.ReplaceAll(strings.ToLower(info.Reason), "_", "-")
}
