package mw

import (
	"context"
	"strings"

	"github.com/luminyra/trans/rpc/internal/chain"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// UnaryService routes unary calls of one service through service and all
// calls of other services through fallback. It refuses streams of the chosen
// service with streamErr before any middleware runs, even if a streaming
// method is later added. Both chains are in outermost-first order.
// It panics if prefix is not "/fully.qualified.Service/" or streamErr is nil.
func UnaryService(prefix string, service, fallback []Server, streamErr error) Server {
	if len(prefix) < 3 || prefix[0] != '/' || prefix[len(prefix)-1] != '/' || !protoreflect.FullName(prefix[1:len(prefix)-1]).IsValid() {
		panic("mw: UnaryService requires a /package.Service/ prefix")
	}
	if streamErr == nil {
		panic("mw: UnaryService requires a stream rejection error")
	}
	selected, _ := ServerChain(service...)
	unary, streams := ServerChain(fallback...)
	match, other, stream := chain.Unary(selected), chain.Unary(unary), chain.Stream(streams)
	return Server{
		Unary: func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			if strings.HasPrefix(info.FullMethod, prefix) {
				return match(ctx, req, info, next)
			}
			return other(ctx, req, info, next)
		},
		Stream: func(impl any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			if strings.HasPrefix(info.FullMethod, prefix) {
				return streamErr
			}
			return stream(impl, ss, info, next)
		},
	}
}
