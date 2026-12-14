package mw_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/luminyra/errs"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLog(t *testing.T) {
	cause := errors.New("connection refused")
	notFound := errs.New("order not found", trans.Status(trans.NotFound))
	for _, stream := range []bool{false, true} {
		for _, tc := range []struct {
			err  error
			want string
		}{
			{nil, "level=DEBUG msg=\"rpc call\" rpc.method=/mwtest.v1.Orders/Get rpc.code=OK duration="},
			{notFound, `level=INFO msg="rpc call" rpc.method=/mwtest.v1.Orders/Get rpc.code=NotFound`},
			{fmt.Errorf("load order: %w", cause), `level=ERROR msg="rpc call" rpc.method=/mwtest.v1.Orders/Get rpc.code=Internal`},
			{status.Error(codes.DeadlineExceeded, "slow"), `level=WARN msg="rpc call" rpc.method=/mwtest.v1.Orders/Get rpc.code=DeadlineExceeded`},
		} {
			var out bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
			err := serverCall(mw.Log(logger, mw.LogConfig{}), stream, t.Context(), method, func(context.Context) error { return tc.err })
			if err != tc.err {
				t.Errorf("the error changed: %v", err)
			}
			got := out.String()
			if !strings.Contains(got, tc.want) {
				t.Errorf("stream=%v: %q, want %q", stream, got, tc.want)
			}
			// The log keeps the cause that the client never sees.
			if tc.err != nil && !strings.Contains(got, tc.err.Error()) {
				t.Errorf("the error is missing: %q", got)
			}
		}
	}
}

func TestLogLevelAndContext(t *testing.T) {
	type key struct{}
	var out bytes.Buffer
	logger := slog.New(contextHandler{slog.NewTextHandler(&out, nil), key{}})
	quiet := mw.Log(logger, mw.LogConfig{Level: func(codes.Code) slog.Level { return slog.LevelDebug }})
	ctx := context.WithValue(t.Context(), key{}, "app-1")
	if err := serverCall(quiet, false, ctx, method, func(context.Context) error { return errors.New("x") }); err == nil {
		t.Fatal("the error was lost")
	}
	if out.Len() != 0 {
		t.Fatalf("a disabled level was logged: %q", out.String())
	}
	loud := mw.Log(logger, mw.LogConfig{Level: func(codes.Code) slog.Level { return slog.LevelInfo }})
	serverCall(loud, false, ctx, method, func(context.Context) error { return nil })
	if !strings.Contains(out.String(), "caller=app-1") {
		t.Fatalf("the call's context was not used: %q", out.String())
	}
	// A nil logger falls back to slog.Default.
	serverCall(mw.Log(nil, mw.LogConfig{}), false, ctx, method, func(context.Context) error { return nil })
}

func TestCodeLevel(t *testing.T) {
	for code, want := range map[codes.Code]slog.Level{
		codes.OK: slog.LevelDebug, codes.Internal: slog.LevelError, codes.Unavailable: slog.LevelError,
		codes.DeadlineExceeded: slog.LevelWarn, codes.PermissionDenied: slog.LevelInfo,
	} {
		if got := mw.CodeLevel(code); got != want {
			t.Errorf("%v: %v, want %v", code, got, want)
		}
	}
}

// contextHandler adds the value under key as caller, as a trace or identity
// handler would.
type contextHandler struct {
	slog.Handler
	key any
}

func (h contextHandler) Handle(ctx context.Context, r slog.Record) error {
	if v, ok := ctx.Value(h.key).(string); ok {
		r.AddAttrs(slog.String("caller", v))
	}
	return h.Handler.Handle(ctx, r)
}

// A quiet Log writes the calls that warn or fail, and no others.
func TestLogQuiet(t *testing.T) {
	for code, want := range map[codes.Code]bool{codes.OK: false, codes.NotFound: false, codes.DeadlineExceeded: true, codes.Internal: true} {
		var out bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
		_ = serverCall(mw.Log(logger, mw.LogConfig{Quiet: true}), false, t.Context(), "/a.B/C", func(context.Context) error {
			if code == codes.OK {
				return nil
			}
			return status.Error(code, "x")
		})
		if got := out.Len() > 0; got != want {
			t.Errorf("%s: written %v", code, got)
		}
	}
}
