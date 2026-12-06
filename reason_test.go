package trans

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/luminyra/errs"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestBusinessReasonPublicMapping(t *testing.T) {
	const domain = "journal.example.com"
	want := &errdetails.ErrorInfo{Domain: domain, Reason: "ENTRY_NOT_FOUND"}
	err := errs.Wrap(errors.New("private storage error"), "private database lookup",
		Status(codes.NotFound), errs.Public.Attr("entry not found"), Reason(domain, want.Reason))
	public := PublicError(err)
	st := status.Convert(public)
	if st.Code() != codes.NotFound || st.Message() != "entry not found" {
		t.Fatalf("public status = %v", st)
	}
	details := st.Details()
	if len(details) != 1 || !proto.Equal(detailInfo(details[0]), want) {
		t.Fatalf("status details = %v, want %v", details, want)
	}

	var roundTrip struct {
		Type    string            `json:"type"`
		Details []json.RawMessage `json:"details"`
	}
	w := httptest.NewRecorder()
	(*Gateway)(nil).WriteError(w, nil, public)
	const wantType = "https://journal.example.com/problems/entry-not-found"
	if err := json.Unmarshal(w.Body.Bytes(), &roundTrip); err != nil || w.Code != 404 || roundTrip.Type != wantType || len(roundTrip.Details) != 1 {
		t.Fatalf("HTTP = %d %s (decode error %v), want 404 and type %q", w.Code, w.Body, err, wantType)
	}
	var detail anypb.Any
	if err := protojson.Unmarshal(roundTrip.Details[0], &detail); err != nil {
		t.Fatal(err)
	}
	var httpInfo errdetails.ErrorInfo
	if err := detail.UnmarshalTo(&httpInfo); err != nil || !proto.Equal(&httpInfo, want) {
		t.Fatalf("HTTP details = %s (decode error %v), want %v", roundTrip.Details[0], err, want)
	}
	if strings.Contains(w.Body.String(), "private") {
		t.Fatalf("HTTP exposed private diagnostics: %s", w.Body)
	}
}

func detailInfo(detail any) *errdetails.ErrorInfo {
	info, _ := detail.(*errdetails.ErrorInfo)
	return info
}

func TestBusinessReasonPreservesTransportStatus(t *testing.T) {
	want := &errdetails.ErrorInfo{Domain: "journal.example.com", Reason: "IMPORT_FAILED"}
	for _, tc := range []struct {
		name string
		err  error
		rpc  codes.Code
		http int
	}{
		{"canceled", context.Canceled, codes.Canceled, 499},
		{"deadline", context.DeadlineExceeded, codes.DeadlineExceeded, http.StatusGatewayTimeout},
		{"body limit", &http.MaxBytesError{Limit: 3}, codes.ResourceExhausted, http.StatusRequestEntityTooLarge},
		{"handshake", handshakeError(http.StatusUnsupportedMediaType), codes.InvalidArgument, http.StatusUnsupportedMediaType},
		{"already filtered handshake", PublicError(handshakeError(http.StatusMethodNotAllowed)), codes.Unimplemented, http.StatusMethodNotAllowed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := errs.Wrap(tc.err, "private import context", Reason(want.Domain, want.Reason))
			public := PublicError(err)
			st := status.Convert(public)
			details := st.Details()
			if st.Code() != tc.rpc || len(details) != 1 || !proto.Equal(detailInfo(details[0]), want) {
				t.Fatalf("public status = %v, details = %v, want %v with %v", st, details, tc.rpc, want)
			}
			// The gateway filters errors again before rendering the response.
			w := httptest.NewRecorder()
			(*Gateway)(nil).WriteError(w, nil, fmt.Errorf("private wrapper: %w", public))
			var problem struct {
				Type    string
				Details []json.RawMessage
			}
			if err := json.Unmarshal(w.Body.Bytes(), &problem); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.http || problem.Type != "https://journal.example.com/problems/import-failed" ||
				len(problem.Details) != 1 || strings.Contains(w.Body.String(), "private") {
				t.Fatalf("HTTP = %d %s", w.Code, w.Body)
			}
		})
	}
}

func TestBusinessReasonWithExistingStatus(t *testing.T) {
	const domain = "journal.example.com"
	annotate := func(err error) error {
		return errs.Wrap(err, "private context", Reason(domain, "ENTRY_NOT_FOUND"))
	}
	preexisting := &errdetails.ErrorInfo{Domain: domain, Reason: "COLLECTION_NOT_FOUND"}
	statusWithDetails, err := status.New(codes.NotFound, "collection not found").WithDetails(
		&errdetails.ResourceInfo{ResourceType: "journal"}, preexisting)
	if err != nil {
		t.Fatal(err)
	}
	plain := status.Error(codes.NotFound, "entry not found")
	for _, tc := range []struct {
		name, reason string
		source       error
		count        int
	}{
		{name: "annotates a native status", source: annotate(plain), count: 1, reason: "ENTRY_NOT_FOUND"},
		{name: "keeps an explicit ErrorInfo and other details", source: annotate(statusWithDetails.Err()), count: 2, reason: preexisting.Reason},
		{name: "masks an untrusted upstream even with a wrapper", source: upstreamError(annotate(plain), nil), count: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := status.Convert(PublicError(tc.source))
			if st.Code() != codes.NotFound {
				t.Fatalf("code = %v, want NOT_FOUND", st.Code())
			}
			details := st.Details()
			if len(details) != tc.count {
				t.Fatalf("details = %v, want %d", details, tc.count)
			}
			if tc.count > 0 {
				info := detailInfo(details[tc.count-1])
				if info.GetReason() != tc.reason || info.GetDomain() != domain {
					t.Fatalf("ErrorInfo = %v, want reason %q in %q", info, tc.reason, domain)
				}
			} else if st.Message() != "Not Found" {
				t.Fatalf("untrusted upstream message = %q", st.Message())
			}
		})
	}
}

func TestUnmarkedHTTPStatusHidesBusinessReason(t *testing.T) {
	source := errs.Wrap(handshakeError(http.StatusUnsupportedMediaType), "private handshake",
		Reason("journal.example.com", "IMPORT_FAILED"))
	// Even a status that already carries ErrorInfo must be filtered at this boundary.
	err := upstreamError(PublicError(source), nil)
	w := httptest.NewRecorder()
	(*Gateway)(nil).WriteError(w, nil, err)
	var problem struct {
		Type    string
		Detail  string
		Details []json.RawMessage
	}
	if err := json.Unmarshal(w.Body.Bytes(), &problem); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusUnsupportedMediaType || problem.Detail != http.StatusText(w.Code) ||
		problem.Type != "" || len(problem.Details) != 0 {
		t.Fatalf("HTTP = %d %s", w.Code, w.Body)
	}
}

func TestInvalidReasonPanics(t *testing.T) {
	for _, tc := range []struct{ domain, name string }{
		{"journal.example.com/private", "ENTRY_NOT_FOUND"},
		{"localhost", "ENTRY_NOT_FOUND"},
		{"journal.example.com.", "ENTRY_NOT_FOUND"},
		{"Journal.example.com", "ENTRY_NOT_FOUND"},
		{"journal.example.com", "entry-not-found"},
		{"journal.example.com", "EntryNotFound"},
		{"journal.example.com", strings.Repeat("A", 64)},
		{strings.Repeat("a.", 127) + "com", "ENTRY_NOT_FOUND"},
	} {
		func() {
			defer func() {
				if p := recover(); p == nil || !strings.Contains(fmt.Sprint(p), "trans: invalid reason") {
					t.Errorf("Reason(%q, %q) panic = %v", tc.domain, tc.name, p)
				}
			}()
			Reason(tc.domain, tc.name)
		}()
	}
}

func TestBusinessReasonAcrossGRPC(t *testing.T) {
	const domain, name = "journal.example.com", "ENTRY_NOT_FOUND"
	business := errs.New("private storage lookup", Status(codes.NotFound),
		errs.Public.Attr("entry missing"), Reason(domain, name))
	for _, tc := range []struct {
		name        string
		endpoint    bool
		wantType    string
		wantMessage string
		wantDetails int
	}{
		{"trans Endpoint", true, "https://journal.example.com/problems/entry-not-found", "entry missing", 1},
		{"unmarked gRPC server", false, "", "Not Found", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply := business
			fail := func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
				return nil, reply
			}
			var server *grpc.Server
			if tc.endpoint {
				server = NewEndpoint("", Options{UnaryInterceptors: []grpc.UnaryServerInterceptor{fail}}).Server()
			} else {
				// Send the same wire status without the Endpoint's public-status trailer.
				reply = PublicError(business)
				server = grpc.NewServer(grpc.UnaryInterceptor(fail))
			}
			server.RegisterService(&echoDesc, &echo{t: t})
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(server.Stop)
			go server.Serve(listener)
			conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { conn.Close() })

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			_, err = (echoClient{conn}).Unary(ctx, wrapperspb.String("entry"))
			st := status.Convert(err)
			details := st.Details()
			if st.Code() != codes.NotFound || st.Message() != "entry missing" || len(details) != 1 {
				t.Fatalf("native gRPC status = %v", st)
			}
			info, ok := details[0].(*errdetails.ErrorInfo)
			if !ok || info.GetDomain() != domain || info.GetReason() != name {
				t.Fatalf("native gRPC details = %v", details)
			}

			gateway := localEchoHTTP(t, Options{Conn: conn})
			w := serve(gateway, httptest.NewRequestWithContext(ctx, http.MethodGet, "/echo/entry", nil))
			var problem struct {
				Type    string
				Detail  string
				Details []json.RawMessage
			}
			if err := json.Unmarshal(w.Body.Bytes(), &problem); err != nil {
				t.Fatal(err)
			}
			if w.Code != http.StatusNotFound || problem.Type != tc.wantType || problem.Detail != tc.wantMessage || len(problem.Details) != tc.wantDetails {
				t.Fatalf("gateway returned %d %s", w.Code, w.Body)
			}
		})
	}
}
