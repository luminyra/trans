package rpc_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// translatorFunc adapts a function to trans.Translator.
type translatorFunc func(language, key string) (string, bool)

func (f translatorFunc) Translate(language, key string, _ map[string]any) (string, bool) {
	return f(language, key)
}

type trailerStream struct {
	grpc.ServerTransportStream
	trailer metadata.MD
}

func (s *trailerStream) SetTrailer(md metadata.MD) error {
	s.trailer = metadata.Join(s.trailer, md)
	return nil
}

type contextServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s contextServerStream) Context() context.Context { return s.ctx }
func (s contextServerStream) SetTrailer(metadata.MD)   {}

func TestOptionsTranslator(t *testing.T) {
	var calls int
	zh := translatorFunc(func(language, key string) (string, bool) {
		calls++
		if language == "boom" {
			panic("translator")
		}
		return "译:" + key, language == "zh"
	})
	// A manual mw.Localize beside the option translates once.
	manual := mw.Localize(zh)
	for name, options := range map[string]rpc.Options{
		"option":          {Translator: zh},
		"option and mw":   {Translator: zh, UnaryInterceptors: []grpc.UnaryServerInterceptor{manual.Unary}, StreamInterceptors: []grpc.StreamServerInterceptor{manual.Stream}},
		"recovered panic": {Translator: zh},
	} {
		options.Logger = slog.New(slog.DiscardHandler)
		unary, stream := options.Interceptors()
		fail := func() error {
			if name == "recovered panic" {
				panic("handler")
			}
			return status.Error(codes.NotFound, "Not Found")
		}
		key := "译:trans/NOT_FOUND"
		if name == "recovered panic" {
			key = "译:trans/INTERNAL"
		}
		for _, language := range []string{"zh", "en", "boom"} {
			if language == "boom" && name != "option" {
				continue
			}
			ts := &trailerStream{}
			ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("accept-language", language))
			ctx = grpc.NewContextWithServerTransportStream(ctx, ts)
			calls = 0
			_, err := unary(ctx, nil, &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) { return nil, fail() })
			translated := language == "zh"
			if got := status.Convert(err).Message(); strings.HasPrefix(got, "译") != translated || translated && got != key {
				t.Errorf("%s %s: %q", name, language, got)
			}
			if translated != (len(ts.trailer.Get(rpc.LocalizedKey)) > 0) {
				t.Errorf("%s %s: trailer %v", name, language, ts.trailer)
			}
			if translated && calls != 1 {
				t.Errorf("%s: translated %d times", name, calls)
			}
			err = stream(nil, contextServerStream{ctx: ctx}, &grpc.StreamServerInfo{}, func(any, grpc.ServerStream) error { return fail() })
			if got := status.Convert(err).Message(); strings.HasPrefix(got, "译") != translated {
				t.Errorf("%s %s stream: %q", name, language, got)
			}
		}
		if _, err := unary(t.Context(), nil, &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) { return nil, nil }); err != nil {
			t.Error(err)
		}
	}
}
