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
	"unicode/utf8"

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

const (
	paramsKey     errs.Key[map[string]any] = "trans.params"
	paramNamesKey errs.Key[[]string]       = "trans.param_names"
)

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
//     joined as below;
//   - "trans/<CODE>", only when the message is the default status text, and
//     "trans/HTTP_405" and so on for a status other than the code's own;
//   - "trans/INVALID_JSON", "trans/INVALID_BODY" (the gateway's message for
//     JSON that does not fit the request message), "trans/INVALID_REQUEST" or
//     "trans/UNREADABLE_BODY" or "trans/INVALID_QUERY" for the fixed messages
//     of this module.
//
// Each veto violation is translated from "veto/<REASON>" with its Params, in
// the message and in the BadRequest details. The param "type" of
// INVALID_TYPE is translated from "veto/type/<name>", and "veto/body" names
// the request body. The joined message names each field with its label,
// "field/<path>", where the path has its indices removed, or else
// "field/<last name>"; a label may use {index} and {position} of the last
// index, from 0 and from 1. A field without a label keeps its path. A field
// and message are joined by "veto/format/field", or by
// "veto/format/labelled" when the label ends in other than an ASCII
// character, violations by "veto/format/separator", and "veto/OMITTED"
// counts those beyond the first 100. Details keep each field and reason.
//
// Status, code, domain and reason do not change. Nothing that p does not
// already show is read into the message, apart from the Params that the
// application passed for it.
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
	joined := false
	if !ok && translated != nil && p.Message == validation.Error() {
		message, ok = joinViolations(t, acceptLanguage, translated), true
		joined = true
	}
	// A validation message is not a status text.
	if !ok && !joined {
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
		message, ok := localizeViolation(t, acceptLanguage, v)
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

func localizeViolation(t Translator, acceptLanguage string, v veto.Violation) (string, bool) {
	if v.Reason == "" {
		return "", false
	}
	params := v.Params
	if name, ok := params["type"].(string); ok && v.Reason == "INVALID_TYPE" {
		word, ok := t.Translate(acceptLanguage, "veto/type/"+name, nil)
		if !ok {
			return "", false // rather than a sentence with an English word
		}
		params = maps.Clone(params)
		params["type"] = word
	}
	message, ok := t.Translate(acceptLanguage, "veto/"+v.Reason, params)
	if !ok {
		return "", false
	}
	if v.Field == "" && strings.HasPrefix(v.Message, bodyPrefix) {
		if body, ok := t.Translate(acceptLanguage, "veto/body", nil); ok {
			message = joinField(t, acceptLanguage, body, true, message)
		}
	}
	return message, true
}

// joinViolations writes the message of e as the language joins fields and
// violations.
func joinViolations(t Translator, acceptLanguage string, e *veto.Error) string {
	separator, ok := t.Translate(acceptLanguage, "veto/format/separator", nil)
	if !ok {
		separator = "; "
	}
	var out strings.Builder
	for i, v := range e.Violations {
		if i > 0 {
			out.WriteString(separator)
		}
		if v.Field == "" {
			out.WriteString(v.Message)
			continue
		}
		label, labelled := fieldLabel(t, acceptLanguage, v.Field)
		if !labelled {
			label = v.Field
		}
		out.WriteString(joinField(t, acceptLanguage, label, labelled, v.Message))
	}
	if e.Omitted > 0 {
		more, ok := t.Translate(acceptLanguage, "veto/OMITTED", map[string]any{"count": e.Omitted})
		if !ok {
			more = "and " + strconv.Itoa(e.Omitted) + " more"
		}
		if len(e.Violations) > 0 {
			out.WriteString(separator)
		}
		out.WriteString(more)
	}
	return out.String()
}

// joinField puts a field's name before the message about it. A label in a
// script such as Chinese takes the language's own form; a path or a label
// that ends in ASCII is set off as veto does.
func joinField(t Translator, acceptLanguage, name string, labelled bool, message string) string {
	key := "veto/format/field"
	if labelled && name != "" && name[len(name)-1] >= utf8.RuneSelf {
		key = "veto/format/labelled"
	}
	if s, ok := t.Translate(acceptLanguage, key, map[string]any{"field": name, "message": message}); ok {
		return s
	}
	return name + " " + message
}

// fieldLabel returns the application's name for a field path such as
// "items[2].sku": "field/items.sku", or else "field/sku".
func fieldLabel(t Translator, acceptLanguage, path string) (string, bool) {
	var params map[string]any
	var plain strings.Builder
	for rest := path; rest != ""; {
		before, after, found := strings.Cut(rest, "[")
		plain.WriteString(before)
		if !found {
			break
		}
		index, after, _ := strings.Cut(after, "]")
		if n, err := strconv.Atoi(index); err == nil {
			params = map[string]any{"index": n, "position": n + 1}
		}
		rest = after
	}
	name := strings.TrimPrefix(plain.String(), ".")
	if name == "" {
		return "", false
	}
	if label, ok := t.Translate(acceptLanguage, "field/"+name, params); ok {
		return label, true
	}
	if at := strings.LastIndexByte(name, '.'); at >= 0 {
		return t.Translate(acceptLanguage, "field/"+name[at+1:], params)
	}
	return "", false
}

// fixedMessageKeys are the keys of the public messages that the transports
// write themselves for a bad request.
var fixedMessageKeys = map[string]string{
	invalidRequest:                        "trans/INVALID_REQUEST",
	"request body is not valid JSON":      "trans/INVALID_JSON",
	"invalid JSON request body":           "trans/INVALID_JSON",
	"invalid ProtoJSON request body":      "trans/INVALID_BODY",
	"expected a single JSON request body": "trans/INVALID_JSON",
	"request body could not be read":      "trans/UNREADABLE_BODY",
	"invalid query string":                "trans/INVALID_QUERY",
	"could not read request body":         "trans/UNREADABLE_BODY",
}

// statusMessageKey returns the key of a message that says no more than the
// status of p, or that this module writes itself, and "" for any other.
func statusMessageKey(p *Problem) string {
	if p.Code == InvalidArgument {
		if key := fixedMessageKeys[p.Message]; key != "" {
			return key
		}
	}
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
		p.Code == DeadlineExceeded && p.Message == context.DeadlineExceeded.Error(),
		p.Code == Unavailable && p.Message == "authentication unavailable",
		p.Code == ResourceExhausted && p.Message == "RPC capacity exhausted":
		return "trans/" + codeNames[p.Code]
	}
	return ""
}

// Messages returns the keys that translate errs, each with the names of the
// parameters that the errors pass, so that a test can check that no locale
// lacks one:
//
//	err := bundle.Require(trans.Messages(errOrderNotFound, errOrderClosed))
//
// Each error needs a business reason, as [Domain.Error] gives, or a veto
// violation, such as one made by a custom rule; Messages panics for any
// other, which no translation could be found for. The parameters are those
// named to [Domain.Error], those of the [Params] in the chain and those of
// the violations. It is meant for tests.
func Messages(errs ...error) map[string]map[string]any {
	out := make(map[string]map[string]any)
	add := func(key string, names []string, params map[string]any) {
		if out[key] == nil {
			out[key] = make(map[string]any)
		}
		for _, name := range names {
			out[key][name] = 0
		}
		maps.Copy(out[key], params)
	}
	for _, err := range errs {
		found := false
		if p := Public(err); p != nil && p.Domain != "" && p.Reason != "" {
			names, _ := paramNamesKey.Outer(err)
			params, _ := paramsKey.Outer(err)
			add(p.Domain+"/"+p.Reason, names, params)
			found = true
		}
		if validation, ok := errors.AsType[*veto.Error](err); ok && validation != nil {
			for _, v := range validation.Violations {
				if v.Reason != "" {
					add("veto/"+v.Reason, nil, v.Params)
					found = true
				}
			}
		}
		if !found {
			panic("trans: Messages needs errors with a business reason or a veto violation")
		}
	}
	return out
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
	fromRequest    bool // read the header when an error is written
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

// WithTranslator returns a context that makes the error writers of requests
// that carry it answer as [Localize] does, in the language of each request's
// Accept-Language header, which is read only when an error is written. They
// add Vary: Accept-Language to the error responses alone. A server that must
// not touch other responses, such as a proxy, or that wants no cost per
// request sets it once:
//
//	server.BaseContext = func(net.Listener) context.Context {
//		return trans.WithTranslator(context.Background(), bundle)
//	}
//
// A nil t returns ctx.
func WithTranslator(ctx context.Context, t Translator) context.Context {
	if t == nil {
		return ctx
	}
	return context.WithValue(ctx, localizationKey{}, &localization{t: t, fromRequest: true})
}

// ContextTranslator returns the translator that [Localize] or
// [WithTranslator] recorded in ctx, or nil.
func ContextTranslator(ctx context.Context) Translator {
	if l, ok := ctx.Value(localizationKey{}).(*localization); ok {
		return l.t
	}
	return nil
}

// LocalizeRequest is [LocalizeProblem] with the translator and language
// that [Localize] or [WithTranslator] recorded for r. Without them, or with a
// nil r, it returns p. A custom error writer calls it between [Public] and
// encoding; WriteError already does.
func LocalizeRequest(r *http.Request, p *Problem, err error) *Problem {
	if r == nil {
		return p
	}
	l, ok := r.Context().Value(localizationKey{}).(*localization)
	if !ok {
		return p
	}
	acceptLanguage := l.acceptLanguage
	if l.fromRequest {
		acceptLanguage = strings.Join(r.Header["Accept-Language"], ",")
	}
	return LocalizeProblem(l.t, acceptLanguage, p, err)
}
