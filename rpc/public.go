package rpc

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc/internal/outbound"
	"github.com/luminyra/veto"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
)

type grpcStatus interface {
	error
	GRPCStatus() *status.Status
}

// Public returns the gRPC status error a client may see for err. It retains a
// native status's message and details while removing private wrappers.
//
// Like [trans.Public], Public lets the outermost explicit trans.Status win:
// when a layer of the chain outside the native status sets a valid one, the
// error is converted with trans.Public, so it has the same status for gRPC
// and HTTP clients. A trans.Status inside the native status, or below it in
// the chain, does not replace the native status.
//
// A status that an outgoing call returned through [Dial]'s default
// interceptors, or through mw.Upstream, is public only when the server that
// produced it was filtered by a Luminyra endpoint. Otherwise Public reports
// a generic message without details, and the code that the caller is
// responsible for: Canceled, DeadlineExceeded and Unavailable are kept,
// ResourceExhausted becomes Unavailable, and other codes, such as
// Unauthenticated, PermissionDenied or InvalidArgument, become Internal.
// The error itself keeps the original status for status.Code and logs.
func Public(err error) error {
	filtered := filter(err)
	if filtered.status.Code() == codes.OK {
		return nil
	}
	return filtered
}

// HTTPProblem filters err and converts its status to an HTTP problem.
// It returns nil, nil when there is no failure.
//
// A gRPC detail that cannot be encoded, such as one whose type this program
// does not know, is left out of the problem, which is complete otherwise.
// The error then names the types left out and why. Log it and answer with
// the problem all the same: the client learns the status, the message and
// the reason that the service meant.
func HTTPProblem(err error) (*trans.Problem, error) {
	filtered := filter(err)
	if filtered.status.Code() == codes.OK {
		return nil, nil
	}
	return filtered.httpProblem()
}

func filter(err error) publicStatus {
	if err == nil {
		return publicStatus{}
	}
	if original, ok := errors.AsType[grpcStatus](err); ok && !explicitStatus(err) {
		var filtered publicStatus
		switch original := original.(type) {
		case localError:
			return original.filtered()
		case outbound.Error:
			return downstream(original)
		case publicStatus:
			filtered = original
		case localizedStatus:
			return original.publicStatus
		default:
			filtered.status = original.GRPCStatus()
		}
		if filtered.status != nil {
			if _, ok := errs.From(err); ok && filtered.status.Code() != codes.OK {
				if p := trans.Public(err); p != nil {
					filtered.status = withReason(filtered.status, p.Domain, p.Reason)
				}
			}
			return filtered
		}
	}
	p := trans.Public(err)
	if p == nil || p.Code == trans.OK {
		return publicStatus{}
	}
	if p.Code == trans.InvalidArgument && len(p.Details) != 0 {
		// A custom Problem provider keeps precedence over validation.
		supplied := customProblem(err)
		if validation, ok := errors.AsType[*veto.Error](err); ok && validation != nil && !supplied {
			return publicValidation(p, validation)
		}
	}
	st := withReason(status.New(codes.Code(p.Code), p.Message), p.Domain, p.Reason)
	filtered := publicStatus{status: st, httpCode: p.Status}
	// A user-supplied problem may also carry HTTP-only JSON details.
	if len(p.Details) != 0 {
		filtered.problem = p
	}
	return filtered
}

// customProblem reports whether err's chain holds its own public form. The
// form that trans.LocalizeError adds is a translation, not a custom one.
func customProblem(err error) bool {
	type problem interface {
		error
		Problem() *trans.Problem
	}
	e, ok := errors.AsType[problem](err)
	if t, translated := e.(interface {
		Localized() bool
		Unwrap() error
	}); translated && t.Localized() {
		return customProblem(t.Unwrap())
	}
	return ok
}

// statusKey reads trans.Status attributes; the key name comes from trans.
var statusKey = errs.Key[trans.Code](trans.Status(trans.OK).Key)

// explicitStatus reports whether a layer of err's chain outside its first
// gRPC status sets a valid trans.Status other than OK. Such a status is the
// one [trans.Public] reports, so it also takes precedence over the gRPC
// status here: both transports then agree on the outermost explicit status.
// The chain is walked in the order errors.As visits it.
func explicitStatus(err error) bool {
	found, _ := statusBefore(err)
	return found
}

// statusBefore walks err until its first gRPC status. It reports whether it
// found an explicit status first, and whether it stopped.
func statusBefore(err error) (found, stop bool) {
	for err != nil {
		switch x := err.(type) {
		case grpcStatus:
			return false, true
		case *errs.Error:
			// x sets the status itself when its cause does not set the
			// same one. An equal value below counts as the cause's, so a
			// status hidden behind a gRPC status never wins.
			if code, ok := statusKey.Outer(x); ok {
				if inner, ok := statusKey.Outer(x.Unwrap()); !ok || inner != code {
					return code > trans.OK && code <= trans.Unauthenticated, true
				}
			}
			err = x.Unwrap()
		case interface{ Unwrap() error }:
			err = x.Unwrap()
		case interface{ Unwrap() []error }:
			for _, branch := range x.Unwrap() {
				if found, stop := statusBefore(branch); stop {
					return found, true
				}
			}
			return false, false
		default:
			return false, false
		}
	}
	return false, false
}

func publicValidation(p *trans.Problem, validation *veto.Error) publicStatus {
	bad := &errdetails.BadRequest{
		FieldViolations: make([]*errdetails.BadRequest_FieldViolation, 0, len(validation.Violations)),
	}
	for _, v := range validation.Violations {
		bad.FieldViolations = append(bad.FieldViolations, &errdetails.BadRequest_FieldViolation{
			Field: v.Field, Description: v.Message, Reason: v.Reason,
		})
	}
	st, err := status.New(codes.InvalidArgument, p.Message).WithDetails(bad)
	if err != nil {
		return publicStatus{status: status.New(codes.Internal, http.StatusText(http.StatusInternalServerError))}
	}
	// BadRequest is represented by the gRPC status, including for HTTP.
	return publicStatus{status: withReason(st, p.Domain, p.Reason)}
}

func withReason(st *status.Status, domain, reason string) *status.Status {
	if domain == "" || reason == "" {
		return st
	}
	info := &errdetails.ErrorInfo{Domain: domain, Reason: reason}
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

type publicStatus struct {
	status   *status.Status
	httpCode int
	problem  *trans.Problem // present only for HTTP-only details
}

func (e publicStatus) Error() string              { return e.status.Err().Error() }
func (e publicStatus) GRPCStatus() *status.Status { return e.status }

func (e publicStatus) Problem() *trans.Problem {
	p, _ := e.httpProblem()
	return p
}

// httpProblem converts e. The error joins those of the details left out.
func (e publicStatus) httpProblem() (*trans.Problem, error) {
	code := trans.Code(e.status.Code())
	p := trans.Problem{Status: code.HTTPStatus(), Code: code, Message: e.status.Message()}
	if e.httpCode != 0 {
		p.Status = e.httpCode
	}
	var omitted []error
	for _, detail := range e.status.Proto().GetDetails() {
		data, err := protojson.Marshal(detail)
		if err != nil {
			omitted = append(omitted, fmt.Errorf("status detail %q: %w", detail.GetTypeUrl(), err))
			continue
		}
		p.Details = append(p.Details, data)
		var info errdetails.ErrorInfo
		if p.Domain == "" && detail.MessageIs(&info) && detail.UnmarshalTo(&info) == nil {
			p.Domain, p.Reason = info.Domain, info.Reason
			if p.Type() == "" {
				p.Domain, p.Reason = "", ""
			}
		}
	}
	if e.problem != nil {
		for _, detail := range e.problem.Details {
			p.Details = append(p.Details, detail.Clone())
		}
	}
	return &p, errors.Join(omitted...)
}

// publicStatusKey marks a status that a Luminyra endpoint has filtered.
const publicStatusKey = outbound.PublicKey

func markPublic(err error, set func(metadata.MD)) error {
	if err = Public(err); err != nil {
		set(metadata.Pairs(publicStatusKey, "1"))
	}
	return err
}

// Upstream keeps a status message from a backend only when an rpc server
// filtered it. Other statuses keep their code with a generic public message.
// Use Public to obtain the filtered error for a response.
//
// Upstream suits a gateway that answers for its backend. It replaces the
// handling that [Dial]'s default interceptors apply to err, which would
// replace most codes with Internal.
func Upstream(err error, trailer metadata.MD) error {
	if e, ok := err.(outbound.Error); ok && e.Public == codes.OK {
		err = e.Err
	}
	switch {
	case err == nil:
		return nil
	case len(trailer.Get(publicStatusKey)) == 0:
		return localError{err}
	case len(trailer.Get(LocalizedKey)) > 0:
		return localizedUpstream{err}
	}
	return err
}

// localError keeps the original error for logs and masks it on the wire.
type localError struct{ err error }

func (e localError) Error() string { return e.err.Error() }
func (e localError) Unwrap() error { return e.err }
func (e localError) GRPCStatus() *status.Status {
	return e.filtered().status
}

func (e localError) filtered() publicStatus {
	source := filter(e.err)
	return generic(trans.Code(source.status.Code()), source.httpCode)
}

// downstream hides the status of an outgoing call. A remote caller is not
// responsible for most of its codes.
func downstream(e outbound.Error) publicStatus {
	code := e.Public
	if code == codes.OK {
		switch code = status.Code(e.Err); code {
		case codes.OK, codes.Canceled, codes.DeadlineExceeded, codes.Unavailable:
		case codes.ResourceExhausted:
			code = codes.Unavailable
		default:
			code = codes.Internal
		}
	}
	return generic(trans.Code(code), 0)
}

// generic returns code with a standard message. A zero httpCode selects the
// code's HTTP status.
func generic(code trans.Code, httpCode int) publicStatus {
	if httpCode == 0 {
		httpCode = code.HTTPStatus()
	}
	message := http.StatusText(httpCode)
	if message == "" {
		if code == trans.Canceled {
			message = "Canceled"
		} else {
			message = codes.Code(code).String()
		}
	}
	return publicStatus{status: status.New(codes.Code(code), message), httpCode: httpCode}
}
