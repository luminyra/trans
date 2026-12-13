package trans

import (
	"log/slog"
	"net/http"

	"github.com/luminyra/errs"
)

// Code is a canonical status code whose values match google.rpc.Code.
type Code uint32

const (
	OK Code = iota
	Canceled
	Unknown
	InvalidArgument
	DeadlineExceeded
	NotFound
	AlreadyExists
	PermissionDenied
	ResourceExhausted
	FailedPrecondition
	Aborted
	OutOfRange
	Unimplemented
	Internal
	Unavailable
	DataLoss
	Unauthenticated
)

// The public code uses the google.rpc.Code spelling.
var codeNames = [...]string{
	OK:                 "OK",
	Canceled:           "CANCELLED",
	Unknown:            "UNKNOWN",
	InvalidArgument:    "INVALID_ARGUMENT",
	DeadlineExceeded:   "DEADLINE_EXCEEDED",
	NotFound:           "NOT_FOUND",
	AlreadyExists:      "ALREADY_EXISTS",
	PermissionDenied:   "PERMISSION_DENIED",
	ResourceExhausted:  "RESOURCE_EXHAUSTED",
	FailedPrecondition: "FAILED_PRECONDITION",
	Aborted:            "ABORTED",
	OutOfRange:         "OUT_OF_RANGE",
	Unimplemented:      "UNIMPLEMENTED",
	Internal:           "INTERNAL",
	Unavailable:        "UNAVAILABLE",
	DataLoss:           "DATA_LOSS",
	Unauthenticated:    "UNAUTHENTICATED",
}

const statusKey errs.Key[Code] = "trans.status"

// Status creates the attribute that gives an errs error its canonical
// status, for errs.New or errs.Wrap:
//
//	errs.New("no rows", trans.Status(trans.NotFound), errs.Public.Attr("job not found"))
//
// [Public] reads it together with errs.Public, each from the outermost error
// of the chain that sets it, so a boundary layer can wrap an error with a
// different status. Give a new errs.Public message along with it, or the
// message a lower layer set is kept:
//
//	errs.Wrap(err, "query orders", trans.Status(trans.Unavailable), errs.Public.Attr("try again later"))
//
// A valid status other than OK takes precedence over the code that [Public]
// would infer from the chain, such as from a veto validation error or a
// context error. errs.Code stays the application's own machine-readable
// code; trans does not interpret it.
func Status(code Code) slog.Attr {
	return statusKey.Attr(code)
}

// String returns the google.rpc.Code spelling, or UNKNOWN for an invalid code.
func (c Code) String() string {
	if c >= Code(len(codeNames)) {
		return codeNames[Unknown]
	}
	return codeNames[c]
}

// HTTPStatus returns the HTTP status corresponding to c.
func (c Code) HTTPStatus() int {
	switch c {
	case OK:
		return http.StatusOK
	case Canceled:
		return 499 // Client Closed Request
	case InvalidArgument, FailedPrecondition, OutOfRange:
		return http.StatusBadRequest
	case DeadlineExceeded:
		return http.StatusGatewayTimeout
	case NotFound:
		return http.StatusNotFound
	case AlreadyExists, Aborted:
		return http.StatusConflict
	case PermissionDenied:
		return http.StatusForbidden
	case ResourceExhausted:
		return http.StatusTooManyRequests
	case Unimplemented:
		return http.StatusNotImplemented
	case Unavailable:
		return http.StatusServiceUnavailable
	case Unauthenticated:
		return http.StatusUnauthorized
	default:
		return http.StatusInternalServerError
	}
}

// rpcCode returns the canonical code for an HTTP error status.
func rpcCode(httpCode int) Code {
	switch httpCode {
	case http.StatusBadRequest, http.StatusUnsupportedMediaType:
		return InvalidArgument
	case http.StatusUnauthorized:
		return Unauthenticated
	case http.StatusForbidden:
		return PermissionDenied
	case http.StatusNotFound:
		return NotFound
	case http.StatusConflict:
		return Aborted
	case http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return Unimplemented
	case http.StatusRequestEntityTooLarge, http.StatusTooManyRequests:
		return ResourceExhausted
	case http.StatusServiceUnavailable:
		return Unavailable
	case http.StatusGatewayTimeout:
		return DeadlineExceeded
	}
	if httpCode < 500 {
		return InvalidArgument
	}
	return Internal
}
