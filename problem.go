package trans

import (
	"cmp"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/luminyra/errs"
	"github.com/luminyra/veto"
)

// Problem is the public form of an error: everything in it is safe to show
// to a client.
type Problem struct {
	// Status is the HTTP status. A gateway's ErrorBody callback may change it.
	Status int
	// Code is the canonical code.
	Code Code
	// Message is the public message.
	Message string
	// Domain and Reason identify the business reason, when the error has one.
	Domain, Reason string
	// Details holds further JSON details, such as ProtoJSON from gRPC status details.
	Details []jsontext.Value
}

// Public returns the problem a client may see for err, or nil for nil.
//
// An error may supply its own public form with a Problem method, which takes
// precedence over everything else. Otherwise a [Status] attribute set by the
// caller decides the code, even when the chain also holds an error that
// would imply one. Without it, the code comes from the chain: a validation
// error from veto becomes HTTP 400 with BadRequest field details, an
// [http.MaxBytesError] 413, an error with an HTTPStatus() int method that
// status, and [context.Canceled] or [context.DeadlineExceeded] their codes.
// Any other error is Internal.
//
// Status, errs.Public and [Reason] are each read from the outermost error of
// the chain that sets them, so a boundary layer overrides what a lower
// layer set. A layer that changes the Status should also give a Public
// message, or the message of a lower layer may no longer match the code.
func Public(err error) *Problem {
	if err == nil {
		return nil
	}
	p := publicProblem(err)
	if p != nil && p.Domain == "" && p.Reason == "" {
		if why, ok := reasonKey.Outer(err); ok && validReason(why.Domain, why.Name) {
			p.Domain, p.Reason = why.Domain, why.Name
		}
	}
	return p
}

func publicProblem(err error) *Problem {
	if e, ok := errors.AsType[interface {
		error
		Problem() *Problem
	}](err); ok {
		return checkedProblem(e.Problem())
	}
	validation, _ := errors.AsType[*veto.Error](err)
	if code, ok := statusKey.Outer(err); ok && code != OK && code < Code(len(codeNames)) {
		if code == InvalidArgument && validation != nil {
			// The explicit status agrees with the validation error, so
			// keep its field details.
			return validationProblem(err, validation)
		}
		return codeProblem(err, code)
	}
	if validation != nil {
		return validationProblem(err, validation)
	}
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return &Problem{Status: http.StatusRequestEntityTooLarge, Code: ResourceExhausted, Message: http.StatusText(http.StatusRequestEntityTooLarge)}
	}
	if e, ok := errors.AsType[interface {
		error
		HTTPStatus() int
	}](err); ok {
		if status := e.HTTPStatus(); status >= 400 && status < 600 {
			return &Problem{Status: status, Code: rpcCode(status), Message: http.StatusText(status)}
		}
	}
	switch {
	case errors.Is(err, context.Canceled):
		return &Problem{Status: Canceled.HTTPStatus(), Code: Canceled, Message: context.Canceled.Error()}
	case errors.Is(err, context.DeadlineExceeded):
		return &Problem{Status: DeadlineExceeded.HTTPStatus(), Code: DeadlineExceeded, Message: context.DeadlineExceeded.Error()}
	}
	return codeProblem(err, Internal)
}

// checkedProblem guards against a Problem method that returns nil or a
// status that cannot be written: without a valid status it uses the code's,
// and without a valid code it reports Internal.
func checkedProblem(p *Problem) *Problem {
	if p != nil && p.Status >= 400 && p.Status <= 599 {
		return p
	}
	if p == nil || p.Code == OK || p.Code >= Code(len(codeNames)) {
		return &Problem{Status: http.StatusInternalServerError, Code: Internal, Message: http.StatusText(http.StatusInternalServerError)}
	}
	fixed := *p
	fixed.Status = p.Code.HTTPStatus()
	return &fixed
}

// codeProblem returns the problem for code with the outermost public message.
func codeProblem(err error, code Code) *Problem {
	message, _ := errs.Public.Outer(err)
	return &Problem{Status: code.HTTPStatus(), Code: code, Message: cmp.Or(message, statusText(code))}
}

// statusText returns the standard public message of code.
func statusText(code Code) string {
	return cmp.Or(http.StatusText(code.HTTPStatus()), "Canceled") // net/http has no text for 499
}

func validationProblem(err error, validation *veto.Error) *Problem {
	data, encodeErr := badRequestJSON(validation)
	if encodeErr != nil {
		return &Problem{Status: http.StatusInternalServerError, Code: Internal, Message: http.StatusText(http.StatusInternalServerError)}
	}
	p := &Problem{Status: http.StatusBadRequest, Code: InvalidArgument, Message: validation.Error(), Details: []jsontext.Value{data}}
	if why, ok := reasonKey.Outer(err); ok && validReason(why.Domain, why.Name) {
		p.Domain, p.Reason = why.Domain, why.Name
		p.Details = append(p.Details, errorInfoJSON(p.Domain, p.Reason))
	}
	return p
}

// badRequestJSON encodes validation as a google.rpc.BadRequest detail.
func badRequestJSON(validation *veto.Error) (jsontext.Value, error) {
	type fieldViolation struct {
		Field       string `json:"field,omitempty"`
		Description string `json:"description,omitempty"`
		Reason      string `json:"reason,omitempty"`
	}
	detail := struct {
		Type       string           `json:"@type"`
		Violations []fieldViolation `json:"fieldViolations,omitempty"`
	}{Type: "type.googleapis.com/google.rpc.BadRequest"}
	for _, v := range validation.Violations {
		detail.Violations = append(detail.Violations, fieldViolation{v.Field, v.Message, v.Reason})
	}
	return json.Marshal(detail)
}

func errorInfoJSON(domain, reason string) jsontext.Value {
	// Reason validates both strings for direct JSON quoting.
	return []byte(`{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"` + reason + `","domain":"` + domain + `"}`)
}

// Type returns the problem type URI or an empty string without a valid reason.
func (p *Problem) Type() string {
	if !validReason(p.Domain, p.Reason) {
		return ""
	}
	return "https://" + p.Domain + "/problems/" + strings.ReplaceAll(strings.ToLower(p.Reason), "_", "-")
}

// MarshalJSON encodes p as RFC 9457 problem details.
func (p *Problem) MarshalJSON() ([]byte, error) {
	typ := p.Type()
	title := http.StatusText(p.Status)
	if p.Status == 499 {
		title = "Client Closed Request"
	}
	details := p.Details
	if len(details) == 0 && typ != "" {
		// Give a plain HTTP error the same public reason detail as a gRPC
		// ErrorInfo.
		details = []jsontext.Value{errorInfoJSON(p.Domain, p.Reason)}
	}
	return json.Marshal(struct {
		Type    string           `json:"type,omitempty"`
		Title   string           `json:"title"`
		Status  int              `json:"status"`
		Detail  string           `json:"detail"`
		Code    string           `json:"code"`
		Details []jsontext.Value `json:"details,omitempty"`
	}{typ, title, p.Status, p.Message, p.Code.String(), details})
}

// WriteError writes Public(err) as an application/problem+json response, in
// the language of the request when [Localize] wraps the handler.
// Call it before the response is committed. Like http.Error, it removes the
// headers that described the successful response, Content-Encoding, ETag,
// Last-Modified and Cache-Control, so that the problem is neither decoded
// as compressed nor cached in its place.
func WriteError(w http.ResponseWriter, r *http.Request, err error) {
	p := Public(err)
	if p == nil {
		return
	}
	p = LocalizeRequest(r, p, err)
	body, encodeErr := p.MarshalJSON()
	if encodeErr != nil {
		p = &Problem{Status: http.StatusInternalServerError, Code: Internal, Message: http.StatusText(http.StatusInternalServerError)}
		body, _ = p.MarshalJSON()
	}
	for _, key := range []string{"Content-Length", "Content-Encoding", "Etag", "Last-Modified", "Cache-Control"} {
		w.Header().Del(key)
	}
	// Localize added it already; WithTranslator leaves it to error responses.
	if r != nil && ContextTranslator(r.Context()) != nil && !slices.Contains(w.Header()["Vary"], "Accept-Language") {
		w.Header().Add("Vary", "Accept-Language")
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(p.Status)
	_, _ = w.Write(append(body, '\n'))
}
