package trans

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/luminyra/errs"
	"github.com/luminyra/veto"
)

// Translator renders a message in the language of an Accept-Language value.
// Translate reports false when it has no message for key, or the message
// needs a parameter that params does not hold. A Bundle or a Reloader of
// github.com/luminyra/glot is a Translator.
type Translator interface {
	Translate(acceptLanguage, key string, params map[string]any) (string, bool)
}

const paramsKey errs.Key[map[string]any] = "trans.params"

// Params creates the attribute that holds the values a translated business
// reason mentions, as name and value pairs:
//
//	return errs.Wrap(errOrderNotFound, "load order", trans.Params("id", id))
//
// A translation of "orders.example.com/ORDER_NOT_FOUND" may then say
// "Order {id} was not found." Clients can read these values in the message,
// so only pass public ones. The outermost Params of a chain wins as a
// whole. A name that is not a string, and a name without a value, are
// ignored.
func Params(kv ...any) slog.Attr {
	params := make(map[string]any, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		if name, ok := kv[i].(string); ok {
			params[name] = kv[i+1]
		}
	}
	return paramsKey.Attr(params)
}

// LocalizeProblem returns p, the public problem of err, in the language that
// acceptLanguage asks t for, or p itself when nothing translates. It does
// not change p.
//
// The message comes from the first of these that t has:
//
//   - "<domain>/<REASON>" of a problem with a business reason, with the
//     [Params] of err;
//   - for a veto validation error whose message p carries, the violations,
//     each from "veto/<REASON>" with its Params, joined as veto does, and
//     "veto/OMITTED" with count for those beyond the first 100;
//   - "trans/<CODE>", only when the message is the default status text. For
//     a status other than the code's own, such as 405, the key is
//     "trans/HTTP_405".
//
// The BadRequest details of a validation error are translated violation by
// violation, keeping each field and reason. Status, code, domain and reason
// do not change. Nothing that p does not already show is read into the
// message, apart from the Params that the application passed for it.
//
// An error that was localized before, such as the result of [LocalizeError]
// or a status from an rpc server that localizes, is left alone.
func LocalizeProblem(t Translator, acceptLanguage string, p *Problem, err error) *Problem {
	out, _ := localizeProblem(t, acceptLanguage, p, err)
	return out
}

// localizeProblem also returns the translated validation error, when t
// translated any of its violations.
func localizeProblem(t Translator, acceptLanguage string, p *Problem, err error) (*Problem, *veto.Error) {
	if t == nil || p == nil || localized(err) {
		return p, nil
	}
	validation, _ := errors.AsType[*veto.Error](err)
	translated := localizeValidation(t, acceptLanguage, validation)

	var message string
	var ok bool
	if p.Domain != "" && p.Reason != "" {
		params, _ := paramsKey.Outer(err)
		message, ok = t.Translate(acceptLanguage, p.Domain+"/"+p.Reason, maps.Clone(params))
	}
	if !ok && translated != nil && p.Message == validation.Error() {
		message, ok = joinViolations(t, acceptLanguage, translated), true
	}
	if !ok {
		if key := statusMessageKey(p); key != "" {
			message, ok = t.Translate(acceptLanguage, key, nil)
		}
	}

	// Replace only the details that were made from the validation error.
	at := -1
	if translated != nil {
		if original, encodeErr := badRequestJSON(validation); encodeErr == nil {
			at = slices.IndexFunc(p.Details, func(d jsontext.Value) bool { return bytes.Equal(d, original) })
		}
	}
	if !ok && at < 0 {
		return p, translated
	}
	out := *p
	if ok {
		out.Message = message
	}
	if at >= 0 {
		if detail, encodeErr := badRequestJSON(translated); encodeErr == nil {
			out.Details = slices.Clone(p.Details)
			out.Details[at] = detail
		}
	}
	return &out, translated
}

// localizeValidation returns validation with translated messages, or nil
// when none translates.
func localizeValidation(t Translator, acceptLanguage string, validation *veto.Error) *veto.Error {
	if validation == nil {
		return nil
	}
	var out *veto.Error
	for i, v := range validation.Violations {
		if v.Reason == "" {
			continue
		}
		message, ok := t.Translate(acceptLanguage, "veto/"+v.Reason, v.Params)
		if !ok {
			continue
		}
		if out == nil {
			out = &veto.Error{Violations: slices.Clone(validation.Violations), Omitted: validation.Omitted}
		}
		out.Violations[i].Message = message
	}
	return out
}

func joinViolations(t Translator, acceptLanguage string, e *veto.Error) string {
	if e.Omitted > 0 {
		if more, ok := t.Translate(acceptLanguage, "veto/OMITTED", map[string]any{"count": e.Omitted}); ok {
			return (&veto.Error{Violations: e.Violations}).Error() + "; " + more
		}
	}
	return e.Error()
}

// statusMessageKey returns the key of a message that says no more than the
// status of p, and "" for any other message.
func statusMessageKey(p *Problem) string {
	text := http.StatusText(p.Status)
	if p.Status != p.Code.HTTPStatus() {
		if text != "" && strings.EqualFold(p.Message, text) {
			return "trans/HTTP_" + strconv.Itoa(p.Status)
		}
		return ""
	}
	switch {
	case p.Code == OK || p.Code >= Code(len(codeNames)):
		return ""
	case text != "" && strings.EqualFold(p.Message, text),
		strings.EqualFold(p.Message, strings.ReplaceAll(codeNames[p.Code], "_", " ")),
		p.Code == Canceled && (p.Message == "Canceled" || p.Message == context.Canceled.Error()),
		p.Code == DeadlineExceeded && p.Message == context.DeadlineExceeded.Error():
		return "trans/" + codeNames[p.Code]
	}
	return ""
}

// localized reports whether err was translated before.
func localized(err error) bool {
	e, ok := errors.AsType[interface {
		error
		Localized() bool
	}](err)
	return ok && e.Localized()
}

// LocalizeError returns err with its public form translated into the
// language that acceptLanguage asks t for, as [LocalizeProblem] does, or
// err itself when nothing translates.
//
// The result wraps err: errors.Is and errors.As see the same chain, its
// Error text is unchanged for logs, and [Public] reports the translated
// problem with the same status, code, reason and details. errors.As for a
// *veto.Error finds a copy with translated messages. For errors returned by
// gRPC handlers, use the Localize interceptor of trans/rpc/mw instead,
// which also handles gRPC statuses.
func LocalizeError(t Translator, acceptLanguage string, err error) error {
	p := Public(err)
	out, validation := localizeProblem(t, acceptLanguage, p, err)
	if out == p {
		return err
	}
	return &localizedError{err: err, problem: out, validation: validation}
}

type localizedError struct {
	err        error
	problem    *Problem
	validation *veto.Error // nil when no violation was translated
}

func (e *localizedError) Error() string   { return e.err.Error() }
func (e *localizedError) Unwrap() error   { return e.err }
func (e *localizedError) Localized() bool { return true }

// Problem returns the translated problem, which the caller may change.
func (e *localizedError) Problem() *Problem {
	p := *e.problem
	p.Details = slices.Clone(p.Details)
	return &p
}

// As gives errors.As the translated copy of a validation error.
func (e *localizedError) As(target any) bool {
	v, ok := target.(**veto.Error)
	if ok && e.validation != nil {
		*v = e.validation
		return true
	}
	return false
}

type localizationKey struct{}

type localization struct {
	t              Translator
	acceptLanguage string
}

// Localize returns middleware that records t and the request's
// Accept-Language header in the request context, so that [WriteError], and
// with it [HandlerFunc], the other middleware of this package and the
// trans/rest gateway, answer errors in that language. It adds Vary:
// Accept-Language to the response. Put it outside the middleware whose
// errors it should translate. A nil t changes nothing.
func Localize(t Translator) Middleware {
	return func(h http.Handler) http.Handler {
		if t == nil {
			return h
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Add("Vary", "Accept-Language")
			l := &localization{t: t, acceptLanguage: strings.Join(r.Header["Accept-Language"], ",")}
			h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), localizationKey{}, l)))
		})
	}
}

// LocalizeRequest is [LocalizeProblem] with the translator and language
// that [Localize] recorded for r. Without them, or with a nil r, it returns
// p. A custom error writer calls it between [Public] and encoding; WriteError
// already does.
func LocalizeRequest(r *http.Request, p *Problem, err error) *Problem {
	if r == nil {
		return p
	}
	l, ok := r.Context().Value(localizationKey{}).(*localization)
	if !ok {
		return p
	}
	return LocalizeProblem(l.t, l.acceptLanguage, p, err)
}
