package rest

import (
	"encoding/json/v2"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"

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
//
// WriteError logs err with the logger of Options.RPC, slog.Default when it
// is nil, as trans.HandlerFunc does: at level Error for a 5xx status and at
// level Debug otherwise. A record holds the HTTP method, the path template
// of the matched binding, the status and err, never the request body or
// its headers. A server-streaming error after the response has started is
// logged the same way. A status detail that the gateway cannot encode, such
// as one of a type it does not know, is left out of the response and logged
// at level Warn.
func (g *Gateway) WriteError(w http.ResponseWriter, r *http.Request, err error) {
	httpCode, contentType, body, ok := g.renderError(r, err)
	if !ok {
		return
	}
	g.logError(r, httpCode, err)
	defer g.boundWrite(w, r)()
	if g.translator(r) != nil && !slices.Contains(w.Header()["Vary"], "Accept-Language") {
		w.Header().Add("Vary", "Accept-Language")
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	body = append(body, '\n')
	if httpCode == http.StatusNoContent || httpCode == http.StatusNotModified {
		// ErrorBody may choose a status that has no body. HTTP/2 would still
		// announce one, and clients then report the response as cut off.
		w.Header().Del("Content-Length")
	} else {
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	}
	w.WriteHeader(httpCode)
	_, _ = w.Write(body)
}

// routeKey is the context key of the matched binding's path template.
type routeKey struct{}

// logError records an error the gateway answers with.
func (g *Gateway) logError(r *http.Request, status int, err error) {
	level := slog.LevelDebug
	if status >= 500 {
		level = slog.LevelError
	}
	g.log(r, level, "http gateway error", slog.Int("status", status), slog.Any("error", err))
}

// log writes a record about r with the logger of Options.RPC.
func (g *Gateway) log(r *http.Request, level slog.Level, msg string, about ...slog.Attr) {
	logger := slog.Default()
	if g != nil && g.opts.RPC.Logger != nil {
		logger = g.opts.RPC.Logger
	}
	if r == nil {
		r = &http.Request{} // WriteError tolerates a missing request.
	}
	ctx := r.Context()
	if !logger.Enabled(ctx, level) {
		return
	}
	attrs := []slog.Attr{slog.String("method", r.Method)}
	if template, ok := ctx.Value(routeKey{}).(string); ok {
		attrs = append(attrs, slog.String("route", template))
	}
	logger.LogAttrs(ctx, level, msg, append(attrs, about...)...)
}

// translator returns what translates the errors of r, or nil.
func (g *Gateway) translator(r *http.Request) trans.Translator {
	if r != nil {
		if t := trans.ContextTranslator(r.Context()); t != nil {
			return t
		}
	}
	if g == nil {
		return nil
	}
	return g.opts.RPC.Translator
}

// localize translates p for r: with the translator of trans.Localize, when it
// wraps the gateway, or else with that of Options.RPC.
func (g *Gateway) localize(r *http.Request, p *trans.Problem, err error) *trans.Problem {
	if out := trans.LocalizeRequest(r, p, err); out != p || g == nil || g.opts.RPC.Translator == nil || r == nil {
		return out
	}
	return trans.LocalizeProblem(g.opts.RPC.Translator, strings.Join(r.Header["Accept-Language"], ","), p, err)
}

// renderError returns false when err does not represent a failure.
func (g *Gateway) renderError(r *http.Request, err error) (int, string, []byte, bool) {
	var p *trans.Problem
	_, routing := err.(httpStatusError)
	_, binding := errors.AsType[*bindError](err)
	if routing || binding {
		// The gateway's own routing and binding errors have no gRPC
		// details to filter. Keep them off the RPC path, so that their
		// violations keep the parameters a translator needs.
		p = trans.Public(err)
	} else {
		var omitted error
		if p, omitted = rpc.HTTPProblem(err); omitted != nil {
			g.log(r, slog.LevelWarn, "http gateway left out error details", slog.Any("error", omitted))
		}
	}
	if p == nil {
		return 0, "", nil, false
	}
	p = g.localize(r, p, err)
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
	data, encodeErr := p.MarshalJSON()
	if encodeErr != nil {
		return renderInternalProblem()
	}
	return p.Status, "application/problem+json", data, true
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
