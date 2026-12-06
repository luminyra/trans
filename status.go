package trans

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans/internal/problem"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

// The public code uses the google.rpc.Code spelling.
var codeNames = [...]string{
	codes.OK:                 "OK",
	codes.Canceled:           "CANCELLED",
	codes.Unknown:            "UNKNOWN",
	codes.InvalidArgument:    "INVALID_ARGUMENT",
	codes.DeadlineExceeded:   "DEADLINE_EXCEEDED",
	codes.NotFound:           "NOT_FOUND",
	codes.AlreadyExists:      "ALREADY_EXISTS",
	codes.PermissionDenied:   "PERMISSION_DENIED",
	codes.ResourceExhausted:  "RESOURCE_EXHAUSTED",
	codes.FailedPrecondition: "FAILED_PRECONDITION",
	codes.Aborted:            "ABORTED",
	codes.OutOfRange:         "OUT_OF_RANGE",
	codes.Unimplemented:      "UNIMPLEMENTED",
	codes.Internal:           "INTERNAL",
	codes.Unavailable:        "UNAVAILABLE",
	codes.DataLoss:           "DATA_LOSS",
	codes.Unauthenticated:    "UNAUTHENTICATED",
}

const statusKey errs.Key[codes.Code] = "trans.status"

// Status creates the attribute that gives an errs error its canonical gRPC
// status, for errs.New or errs.Wrap:
//
//	errs.New("no rows", trans.Status(codes.NotFound), errs.Public.Attr("job not found"))
//
// [PublicError] reads it together with errs.Public. errs.Code stays the
// application's own machine-readable code; trans does not interpret it.
func Status(code codes.Code) slog.Attr {
	return statusKey.Attr(code)
}

// httpStatusError retains the HTTP status when several HTTP errors share one gRPC code.
type httpStatusError struct {
	httpCode int
	status   *status.Status
}

func newHTTPStatusError(httpCode int) httpStatusError {
	return httpStatusError{httpCode, status.New(rpcCode(httpCode), http.StatusText(httpCode))}
}

func (e httpStatusError) Error() string              { return http.StatusText(e.httpCode) }
func (e httpStatusError) GRPCStatus() *status.Status { return e.status }

func (e httpStatusError) withReason(err error) httpStatusError {
	if _, masked := errors.AsType[localError](err); masked {
		return newHTTPStatusError(e.httpCode)
	}
	e.status = statusWithReason(e.status, err)
	return e
}

// statusCoder is an error that names its HTTP status, such as a rejected SSE
// or WebSocket handshake.
type statusCoder interface {
	error
	HTTPStatus() int
}

// rpcCode returns the gRPC code for an HTTP error status.
func rpcCode(httpCode int) codes.Code {
	switch httpCode {
	case http.StatusBadRequest, http.StatusUnsupportedMediaType:
		return codes.InvalidArgument
	case http.StatusUnauthorized:
		return codes.Unauthenticated
	case http.StatusForbidden:
		return codes.PermissionDenied
	case http.StatusNotFound:
		return codes.NotFound
	case http.StatusConflict:
		return codes.Aborted
	case http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return codes.Unimplemented
	case http.StatusRequestEntityTooLarge, http.StatusTooManyRequests:
		return codes.ResourceExhausted
	case http.StatusServiceUnavailable:
		return codes.Unavailable
	case http.StatusGatewayTimeout:
		return codes.DeadlineExceeded
	}
	if httpCode < 500 {
		return codes.InvalidArgument
	}
	return codes.Internal
}

// PublicError returns the status a client may see for err:
//
//   - an error with a gRPC status, such as one from status.Error, keeps its
//     code and message;
//   - an error with an HTTPStatus() int method, such as a rejected SSE or
//     WebSocket handshake, keeps that status with its standard text;
//   - a context cancellation or deadline keeps its code;
//   - otherwise the code comes from a [Status] attribute and the message from
//     errs.Public, falling back to codes.Internal and a generic message.
//
// A valid [Reason] attribute is exported as ErrorInfo. An existing status
// keeps its public message and details, including any existing ErrorInfo.
// Endpoint and in-process calls apply PublicError to every handler error.
func PublicError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return newHTTPStatusError(http.StatusRequestEntityTooLarge).withReason(err)
	}
	if e, ok := errors.AsType[httpStatusError](err); ok {
		return e.withReason(err)
	}
	if e, ok := errors.AsType[statusCoder](err); ok {
		if c := e.HTTPStatus(); c >= 400 && c < 600 {
			return newHTTPStatusError(c).withReason(err)
		}
	}
	// A wrapper may contain private diagnostic context. Only the original status is public.
	if original, ok := errors.AsType[interface {
		error
		GRPCStatus() *status.Status
	}](err); ok {
		if st := original.GRPCStatus(); st != nil {
			if _, masked := original.(localError); masked {
				return st.Err()
			}
			return statusWithReason(st, err).Err()
		}
	}
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, cause) {
			return statusWithReason(status.FromContextError(cause), err).Err()
		}
	}
	code, ok := statusKey.From(err)
	if !ok || code == codes.OK || code >= codes.Code(len(codeNames)) {
		code = codes.Internal
	}
	message, ok := errs.Public.From(err)
	if !ok || message == "" {
		message = defaultMessage(code)
	}
	return statusWithReason(status.New(code, message), err).Err()
}

func defaultMessage(code codes.Code) string {
	if message := http.StatusText(httpStatus(code)); message != "" {
		return message
	}
	return code.String()
}

// publicStatusKey marks a status that a trans Endpoint filtered with PublicError.
const publicStatusKey = "trans-public-status"

func markPublic(err error, set func(metadata.MD)) error {
	if err = PublicError(err); err != nil {
		set(metadata.Pairs(publicStatusKey, "1"))
	}
	return err
}

// upstreamError keeps an RPC status message only when the backend marked it as
// filtered. Statuses created by the client, such as dial failures, can name
// internal addresses; browsers receive only their code and a generic message.
func upstreamError(err error, trailer metadata.MD) error {
	if err == nil || len(trailer.Get(publicStatusKey)) > 0 {
		return err
	}
	return localError{err}
}

// localError reports a generic public status while keeping the original error for logs.
type localError struct{ err error }

func (e localError) Error() string { return e.err.Error() }
func (e localError) Unwrap() error { return e.err }
func (e localError) GRPCStatus() *status.Status {
	code := status.Code(PublicError(e.err))
	return status.New(code, defaultMessage(code))
}

// WriteError writes err, filtered by PublicError, as the response to r. It
// uses Options.ErrorBody when set and RFC 9457 problem details otherwise, so
// handlers and middleware around the gateway can answer in the same format.
// Call it before the response is committed.
func (g *Gateway) WriteError(w http.ResponseWriter, r *http.Request, err error) {
	httpCode, contentType, body, ok := g.renderError(r, err)
	if !ok {
		return
	}
	w.Header().Del("Content-Length")
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(httpCode)
	_, _ = w.Write(append(body, '\n'))
}

// renderError returns the HTTP status, media type and body for err, as
// Options.ErrorBody or problem details give them. It reports false for nil.
func (g *Gateway) renderError(r *http.Request, err error) (int, string, []byte, bool) {
	err = PublicError(err)
	if err == nil {
		return 0, "", nil, false
	}
	st := status.Convert(err)
	httpCode := httpStatus(st.Code())
	if e, ok := err.(httpStatusError); ok {
		httpCode = e.httpCode
	}
	if g != nil && g.opts.ErrorBody != nil {
		e := &Error{Status: httpCode, Code: codeName(st.Code()), Message: st.Message(), status: st}
		body := g.opts.ErrorBody(r, e)
		if e.Status >= 200 && e.Status <= 599 {
			httpCode = e.Status
		}
		if body != nil {
			data, err := json.Marshal(body)
			if err == nil {
				return httpCode, "application/json", data, true
			}
			httpCode, st = http.StatusInternalServerError, status.New(codes.Internal, defaultMessage(codes.Internal))
		}
	}
	httpCode, body := problemJSON(httpCode, st)
	return httpCode, "application/problem+json", body, true
}

// problemJSON encodes st as RFC 9457 problem details. Details that cannot
// be encoded turn the problem into a generic 500.
func problemJSON(httpCode int, st *status.Status) (int, []byte) {
	var details []jsontext.Value
	var typ string
	for _, d := range st.Proto().GetDetails() {
		data, err := protojson.Marshal(d)
		if err != nil {
			const internal = http.StatusInternalServerError
			return internal, problem.Marshal("", internal, codeNames[codes.Internal], http.StatusText(internal), nil)
		}
		details = append(details, data)
		var info errdetails.ErrorInfo
		if typ == "" && d.MessageIs(&info) && d.UnmarshalTo(&info) == nil {
			typ = reasonType(&info)
		}
	}
	return httpCode, problem.Marshal(typ, httpCode, codeName(st.Code()), st.Message(), details)
}

// Error is the public form of an error before the response starts, as
// Options.ErrorBody receives it. Everything in it has passed through
// PublicError and is safe to show to a browser.
type Error struct {
	// Status is the HTTP status of the response. Options.ErrorBody may change
	// it, for example to 200 for clients that read the code from the body;
	// values outside 200-599 are ignored.
	Status int
	// Code is the gRPC code name in google.rpc.Code spelling, such as
	// NOT_FOUND.
	Code string
	// Message is the public message.
	Message string

	status *status.Status
}

// Error returns the public message.
func (e *Error) Error() string { return e.Message }

// GRPCStatus returns the public gRPC status, including its details.
func (e *Error) GRPCStatus() *status.Status { return e.status }

func codeName(code codes.Code) string {
	if code >= codes.Code(len(codeNames)) {
		code = codes.Unknown
	}
	return codeNames[code]
}

func httpStatus(code codes.Code) int {
	switch code {
	case codes.OK:
		return http.StatusOK
	case codes.Canceled:
		return 499 // Client Closed Request
	case codes.InvalidArgument, codes.FailedPrecondition, codes.OutOfRange:
		return http.StatusBadRequest
	case codes.DeadlineExceeded:
		return http.StatusGatewayTimeout
	case codes.NotFound:
		return http.StatusNotFound
	case codes.AlreadyExists, codes.Aborted:
		return http.StatusConflict
	case codes.PermissionDenied:
		return http.StatusForbidden
	case codes.ResourceExhausted:
		return http.StatusTooManyRequests
	case codes.Unimplemented:
		return http.StatusNotImplemented
	case codes.Unavailable:
		return http.StatusServiceUnavailable
	case codes.Unauthenticated:
		return http.StatusUnauthorized
	default:
		return http.StatusInternalServerError
	}
}

// errInvalidMessage reports a WebSocket message that is not the declared
// request. The ws server closes the session with 1007 for it.
var errInvalidMessage error = invalidMessage{}

type invalidMessage struct{}

func (invalidMessage) Error() string           { return "invalid WebSocket message" }
func (invalidMessage) WebSocketCloseCode() int { return 1007 }
