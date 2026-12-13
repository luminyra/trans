package rpc

import (
	"errors"
	"net/http"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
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
func Public(err error) error {
	filtered := filter(err)
	if filtered.status.Code() == codes.OK {
		return nil
	}
	return filtered
}

// HTTPProblem filters err and converts its status to an HTTP problem.
// It returns nil, nil when there is no failure. If a gRPC detail cannot be
// encoded, it returns the mapped status, code and message without details,
// along with the conversion error. The caller can use these fields in a
// custom body or fall back to a generic problem when writing the response.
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
		case publicStatus:
			filtered = original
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
		_, supplied := errors.AsType[interface {
			error
			Problem() *trans.Problem
		}](err)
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
	p, err := e.httpProblem()
	if err != nil {
		return &trans.Problem{Status: http.StatusInternalServerError, Code: trans.Internal, Message: http.StatusText(http.StatusInternalServerError)}
	}
	return p
}

func (e publicStatus) httpProblem() (*trans.Problem, error) {
	code := trans.Code(e.status.Code())
	p := trans.Problem{Status: code.HTTPStatus(), Code: code, Message: e.status.Message()}
	if e.httpCode != 0 {
		p.Status = e.httpCode
	}
	for _, detail := range e.status.Proto().GetDetails() {
		data, err := protojson.Marshal(detail)
		if err != nil {
			p.Details = nil
			p.Domain, p.Reason = "", ""
			return &p, err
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
	return &p, nil
}

// publicStatusKey marks a status that a Luminyra endpoint has filtered.
const publicStatusKey = "trans-public-status"

func markPublic(err error, set func(metadata.MD)) error {
	if err = Public(err); err != nil {
		set(metadata.Pairs(publicStatusKey, "1"))
	}
	return err
}

// Upstream keeps a status message from a backend only when an rpc server
// filtered it. Other statuses keep their code with a generic public message.
// Use Public to obtain the filtered error for a response.
func Upstream(err error, trailer metadata.MD) error {
	if err == nil || len(trailer.Get(publicStatusKey)) > 0 {
		return err
	}
	return localError{err}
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
	code := trans.Code(source.status.Code())
	httpCode := code.HTTPStatus()
	if source.httpCode != 0 {
		httpCode = source.httpCode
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
