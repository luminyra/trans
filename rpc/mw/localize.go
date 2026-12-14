package mw

import (
	"context"
	"strings"

	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// Localize translates the errors of unary and streaming RPCs into the
// language of the call's accept-language metadata with t, as
// [rpc.LocalizeError] describes: business reasons, veto violations and
// default status messages. It sets the [rpc.LocalizedKey] trailer on a
// translated error. A call without the metadata gets t's default language.
// A nil t changes nothing.
//
// A server built from rpc.Options, NewEndpoint or rest.NewServer needs only
// the Translator field of those options, which also covers the gateway's HTTP
// errors; use Localize for chains assembled by hand. Using both translates
// once.
//
// Put it first, or right after [Log] and [Recover], so that it sees the
// errors of the other middleware, of [MapErrors] and of request validation,
// which runs after every interceptor in rpc.Options. The errors rpc.Public
// and the gateway produce are then translated at most once.
//
// The trans/rest gateway forwards the Accept-Language request header as this
// metadata. To keep the language across your own service calls, list
// accept-language in [Propagate] and add [PropagateOutgoing] to the client.
func Localize(t trans.Translator) Server {
	if t == nil {
		return Server{}
	}
	return wrapServer(func(ctx context.Context, _ string, _ bool, next func(context.Context) error) error {
		err := next(ctx)
		if err == nil {
			return nil
		}
		language := strings.Join(metadata.ValueFromIncomingContext(ctx, "accept-language"), ",")
		out := rpc.LocalizeError(t, language, err)
		if l, ok := out.(interface{ Localized() bool }); ok && l.Localized() {
			_ = grpc.SetTrailer(ctx, metadata.Pairs(rpc.LocalizedKey, "1"))
		}
		return out
	})
}
