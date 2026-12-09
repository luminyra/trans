package trans

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"net/http"
	"strings"

	"github.com/luminyra/errs"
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
// An error may supply its own public form with a Problem method.
func Public(err error) *Problem {
	if err == nil {
		return nil
	}
	p := publicProblem(err)
	if p != nil && p.Domain == "" && p.Reason == "" {
		if why, ok := reasonKey.From(err); ok && validReason(why.Domain, why.Name) {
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
		return e.Problem()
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
	code, _ := statusKey.From(err)
	if code == OK || code >= Code(len(codeNames)) {
		code = Internal
	}
	status := code.HTTPStatus()
	message, _ := errs.Public.From(err)
	if message == "" {
		message = http.StatusText(status)
		if message == "" {
			message = "Canceled"
		}
	}
	return &Problem{Status: status, Code: code, Message: message}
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
		// ErrorInfo. Reason validates both strings for direct JSON quoting.
		details = []jsontext.Value{[]byte(`{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"` +
			p.Reason + `","domain":"` + p.Domain + `"}`)}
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

// WriteError writes Public(err) as an application/problem+json response.
// Call it before the response is committed.
func WriteError(w http.ResponseWriter, r *http.Request, err error) {
	p := Public(err)
	if p == nil {
		return
	}
	body, encodeErr := p.MarshalJSON()
	if encodeErr != nil {
		p = &Problem{Status: http.StatusInternalServerError, Code: Internal, Message: http.StatusText(http.StatusInternalServerError)}
		body, _ = p.MarshalJSON()
	}
	w.Header().Del("Content-Length")
	w.Header().Set("Content-Type", "application/problem+json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(p.Status)
	_, _ = w.Write(append(body, '\n'))
}
