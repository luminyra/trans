package rest

import (
	"encoding/json/v2"
	"net/http"
	"slices"

	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
)

type httpStatusError int

func newHTTPStatusError(status int) httpStatusError { return httpStatusError(status) }

func (e httpStatusError) Error() string   { return http.StatusText(int(e)) }
func (e httpStatusError) HTTPStatus() int { return int(e) }

// WriteError writes a public form of err as the response to r. It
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

// renderError returns false when err does not represent a failure.
func (g *Gateway) renderError(r *http.Request, err error) (int, string, []byte, bool) {
	var p *trans.Problem
	var detailsErr error
	if _, ok := err.(httpStatusError); ok {
		// The gateway's own routing and binding errors have no gRPC
		// status or details to filter. Keep them off the RPC path.
		p = trans.Public(err)
	} else {
		p, detailsErr = rpc.HTTPProblem(err)
	}
	if p == nil {
		return 0, "", nil, false
	}
	if g != nil && g.opts.ErrorBody != nil {
		// Keep the original fields for the default response. The callback
		// can choose a different status or return its own JSON body.
		callback := *p
		callback.Details = slices.Clone(p.Details)
		for i, detail := range callback.Details {
			callback.Details[i] = detail.Clone()
		}
		body := g.opts.ErrorBody(r, &callback)
		if callback.Status >= 200 && callback.Status <= 599 {
			p.Status = callback.Status
		}
		if body != nil {
			data, err := json.Marshal(body)
			if err == nil {
				return p.Status, "application/json", data, true
			}
			return renderInternalProblem()
		}
	}
	if detailsErr == nil {
		data, err := p.MarshalJSON()
		if err == nil {
			return p.Status, "application/problem+json", data, true
		}
	}
	return renderInternalProblem()
}

func renderInternalProblem() (int, string, []byte, bool) {
	fallback := internalProblem()
	data, _ := fallback.MarshalJSON()
	return fallback.Status, "application/problem+json", data, true
}

func internalProblem() *trans.Problem {
	return &trans.Problem{Status: http.StatusInternalServerError, Code: trans.Internal, Message: http.StatusText(http.StatusInternalServerError)}
}

// errInvalidMessage reports a WebSocket message that is not the declared
// request. The ws server closes the session with 1007 for it.
var errInvalidMessage error = invalidMessage{}

type invalidMessage struct{}

func (invalidMessage) Error() string           { return "invalid WebSocket message" }
func (invalidMessage) WebSocketCloseCode() int { return 1007 }
