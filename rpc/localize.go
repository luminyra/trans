package rpc

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
	"github.com/luminyra/veto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

// LocalizedKey is the trailer key with which a server marks a status whose
// message it has translated, so that a gateway does not translate it again.
// The Localize interceptor of trans/rpc/mw sets it.
const LocalizedKey = "trans-localized"

// LocalizeError returns err as the public gRPC error for it, like [Public],
// translated into the language that acceptLanguage asks t for. It returns
// err unchanged when nothing translates. The result wraps err, so errors.Is,
// errors.As and logs see the original, and its status is the translated one.
//
// The keys and the rules are those of [trans.LocalizeProblem]: the message
// comes from the business reason, the veto violations or the default status
// text, and each BadRequest violation that came from a veto error is
// translated with its Params. Codes, fields, reasons and other details are
// unchanged. Most programs use the Localize interceptor of trans/rpc/mw,
// which calls this.
func LocalizeError(t trans.Translator, acceptLanguage string, err error) error {
	if t == nil || err == nil || isLocalized(err) {
		return err
	}
	filtered := filter(err)
	if filtered.status.Code() == codes.OK {
		return err
	}
	st := filtered.status.Proto() // a copy
	public := &trans.Problem{Code: trans.Code(st.GetCode()), Message: st.GetMessage(), Status: filtered.httpCode}
	if public.Status == 0 {
		public.Status = public.Code.HTTPStatus()
	}
	if len(st.GetDetails()) > 0 {
		var info errdetails.ErrorInfo
		for _, detail := range st.GetDetails() {
			if detail.MessageIs(&info) && detail.UnmarshalTo(&info) == nil {
				public.Domain, public.Reason = info.GetDomain(), info.GetReason()
				break
			}
		}
	}
	changed := false
	if message := trans.LocalizeProblem(t, acceptLanguage, public, err).Message; message != public.Message {
		st.Message, changed = message, true
	}
	if validation, ok := errors.AsType[*veto.Error](err); ok && validation != nil {
		changed = localizeBadRequest(t, acceptLanguage, st, validation) || changed
	}
	if !changed {
		return err
	}
	out := publicStatus{status: status.FromProto(st), httpCode: filtered.httpCode}
	if filtered.problem != nil {
		problem := *filtered.problem
		problem.Message = st.GetMessage()
		out.problem = &problem
	}
	return localizedStatus{publicStatus: out, cause: err}
}

// localizeBadRequest translates the violations of the BadRequest in st that
// was made from validation.
func localizeBadRequest(t trans.Translator, acceptLanguage string, st *spb.Status, validation *veto.Error) bool {
	translated, ok := errors.AsType[*veto.Error](trans.LocalizeError(t, acceptLanguage, validation))
	if !ok || translated == validation {
		return false
	}
	for i, detail := range st.GetDetails() {
		bad := new(errdetails.BadRequest)
		if !detail.MessageIs(bad) || detail.UnmarshalTo(bad) != nil || !describes(bad, validation) {
			continue
		}
		for n, violation := range bad.FieldViolations {
			violation.Description = translated.Violations[n].Message
		}
		encoded := new(anypb.Any)
		if anypb.MarshalFrom(encoded, bad, proto.MarshalOptions{Deterministic: true}) != nil {
			return false
		}
		st.Details[i] = encoded
		return true
	}
	return false
}

// describes reports whether bad lists exactly the violations of validation.
func describes(bad *errdetails.BadRequest, validation *veto.Error) bool {
	if len(bad.GetFieldViolations()) != len(validation.Violations) {
		return false
	}
	for i, got := range bad.GetFieldViolations() {
		want := validation.Violations[i]
		if got.GetField() != want.Field || got.GetReason() != want.Reason || got.GetDescription() != want.Message {
			return false
		}
	}
	return true
}

func isLocalized(err error) bool {
	e, ok := errors.AsType[interface {
		error
		Localized() bool
	}](err)
	return ok && e.Localized()
}

// localizedStatus is a translated public status over the error it was made
// from.
type localizedStatus struct {
	publicStatus
	cause error
}

func (e localizedStatus) Error() string   { return e.cause.Error() }
func (e localizedStatus) Unwrap() error   { return e.cause }
func (e localizedStatus) Localized() bool { return true }

// localizedUpstream marks a status that its server translated.
type localizedUpstream struct{ err error }

func (e localizedUpstream) Error() string   { return e.err.Error() }
func (e localizedUpstream) Unwrap() error   { return e.err }
func (e localizedUpstream) Localized() bool { return true }

// localizer is the interceptor pair of Options.Translator. It runs outside
// panic recovery, so it recovers from the translator itself.
type localizer struct {
	t      trans.Translator
	logger *slog.Logger
}

func (l localizer) translate(ctx context.Context, err error) error {
	language := strings.Join(metadata.ValueFromIncomingContext(ctx, "accept-language"), ",")
	out := err
	if p := errs.Recover(func() { out = LocalizeError(l.t, language, err) }); p != nil {
		cmp.Or(l.logger, slog.Default()).LogAttrs(ctx, slog.LevelError, "translator panic", slog.Any("panic", p))
		return err
	}
	if isLocalized(out) {
		_ = grpc.SetTrailer(ctx, metadata.Pairs(LocalizedKey, "1"))
	}
	return out
}

func (l localizer) unary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	resp, err := handler(ctx, req)
	if err != nil {
		err = l.translate(ctx, err)
	}
	return resp, err
}

func (l localizer) stream(impl any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	err := handler(impl, ss)
	if err != nil {
		err = l.translate(ss.Context(), err)
	}
	return err
}
