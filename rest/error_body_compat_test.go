package rest

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/luminyra/trans"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestErrorBodyCompatibility(t *testing.T) {
	const message = "order is no longer available"
	native, err := status.New(codes.FailedPrecondition, message).WithDetails(wrapperspb.String("order-42"))
	if err != nil {
		t.Fatal(err)
	}
	bad := native.Proto()
	bad.Details = append(bad.Details, &anypb.Any{TypeUrl: "example.test/unknown"})
	unencodable := status.FromProto(bad).Err()

	type customBody struct {
		Status  int    `json:"status"`
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	for _, tc := range []struct {
		name   string
		err    error
		status int
		result string
	}{
		{"custom_body", unencodable, 400, "custom"},
		{"custom_status", unencodable, 422, "custom"},
		{"invalid_status_override", unencodable, 99, "custom"},
		{"nil_body", unencodable, 422, "nil"},
		{"unencodable_body", unencodable, 422, "unencodable"},
		{"default_body_preserves_fields", native.Err(), 422, "nil"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			g := New(nil, Options{ErrorBody: func(_ *http.Request, p *trans.Problem) any {
				calls++
				if p.Status != 400 || p.Code != trans.FailedPrecondition || p.Message != message {
					t.Errorf("callback received status %d, code %v, message %q", p.Status, p.Code, p.Message)
				}
				body := customBody{p.Status, p.Code.String(), p.Message}
				p.Status, p.Code, p.Message = tc.status, trans.Internal, "modified"
				if tc.name == "default_body_preserves_fields" {
					if len(p.Details) != 1 {
						t.Fatalf("callback received %d details, want 1", len(p.Details))
					}
					p.Details[0][0] = '['
				} else if len(p.Details) != 0 {
					t.Fatalf("callback received %d details after conversion failed", len(p.Details))
				}
				switch tc.result {
				case "custom":
					return body
				case "unencodable":
					return func() {}
				}
				return nil
			}})
			w := httptest.NewRecorder()
			w.Header().Set("Content-Length", "0")
			g.WriteError(w, httptest.NewRequest("GET", "/orders/42", nil), fmt.Errorf("private wrapper: %w", tc.err))
			if calls != 1 {
				t.Fatalf("ErrorBody called %d times", calls)
			}
			checkHTTPGolden(t, w)
		})
	}
}
