package mw_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/luminyra/resil"
	"github.com/luminyra/trans/rpc/mw"
)

func TestUnaryService(t *testing.T) {
	const prefix = "/mwtest.v1.Admin/"
	rejected := errors.New("admin stream")
	handlerErr := errors.New("handler")
	type path struct{}
	step := func(name string) mw.Server {
		return mw.Identify(func(ctx context.Context, _ string) (context.Context, error) {
			prior, _ := ctx.Value(path{}).(string)
			return context.WithValue(ctx, path{}, prior+name), nil
		})
	}
	route := mw.UnaryService(prefix, []mw.Server{step("a"), {}, step("b")}, []mw.Server{step("x"), step("y")}, rejected)
	for _, tc := range []struct {
		method string
		stream bool
		want   string
	}{
		{prefix + "Get", false, "ab"},
		{"/mwtest.v1.AdminExtra/Get", false, "xy"},
		{method, true, "xy"},
		{prefix + "Watch", true, ""},
	} {
		t.Run(fmt.Sprintf("%s/stream=%v", tc.method, tc.stream), func(t *testing.T) {
			err := serverCall(route, tc.stream, t.Context(), tc.method, func(ctx context.Context) error {
				if got := ctx.Value(path{}); got != tc.want || tc.want == "" {
					t.Fatalf("handler reached via %v, want %q", got, tc.want)
				}
				return handlerErr
			})
			want := handlerErr
			if tc.want == "" {
				want = rejected
			}
			if err != want {
				t.Fatalf("got %v, want %v", err, want)
			}
		})
	}
}

func TestUnaryServiceInvalid(t *testing.T) {
	for _, prefix := range []string{"", "Admin/", "/Admin", "/Admin/Call/", "/Admin/"} {
		t.Run(prefix, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("accepted invalid service or missing rejection")
				}
			}()
			var rejection error
			if prefix != "/Admin/" {
				rejection = errors.New("no streams")
			}
			mw.UnaryService(prefix, nil, nil, rejection)
		})
	}
}

func TestBulkheadWithRejection(t *testing.T) {
	b, err := resil.NewBulkhead(resil.BulkheadConfig{MaxConcurrent: 1})
	if err != nil {
		t.Fatal(err)
	}
	rejected := errors.New("busy")
	m := mw.BulkheadWithRejection(b, rejected)
	for _, stream := range []bool{false, true} {
		err := serverCall(m, stream, t.Context(), method, func(ctx context.Context) error {
			if err := serverCall(m, stream, ctx, method, func(context.Context) error {
				t.Fatal("admitted while full")
				return nil
			}); err != rejected {
				t.Fatalf("got %v, want %v", err, rejected)
			}
			return resil.ErrFull
		})
		if err != resil.ErrFull {
			t.Fatalf("changed handler error: %v", err)
		}
	}
}
