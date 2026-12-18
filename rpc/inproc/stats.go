package inproc

import (
	"context"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
	"google.golang.org/protobuf/proto"
)

// rpcStats reports one in-process call to stats handlers the way a gRPC
// server's transport does. A nil *rpcStats reports nothing, so calls without
// handlers pay for no events. Payload lengths are the messages' encoded
// sizes; nothing is compressed or framed.
type rpcStats struct {
	ctx      context.Context
	handlers []stats.Handler
	begin    time.Time
	method   string
	peer     *peer.Peer
}

func startStats(ctx context.Context, handlers []stats.Handler, method string, clientStream, serverStream bool) (context.Context, *rpcStats) {
	if len(handlers) == 0 {
		return ctx, nil
	}
	info := &stats.RPCTagInfo{FullMethodName: method}
	for _, h := range handlers {
		ctx = h.TagRPC(ctx, info)
	}
	p, ok := peer.FromContext(ctx)
	if !ok {
		p = &localPeer
	}
	s := &rpcStats{ctx: ctx, handlers: handlers, begin: time.Now(), method: method, peer: p}
	md, _ := metadata.FromIncomingContext(ctx)
	s.handle(&stats.Begin{BeginTime: s.begin, IsClientStream: clientStream, IsServerStream: serverStream})
	s.handle(&stats.InHeader{Header: md, FullMethod: method, RemoteAddr: p.Addr, LocalAddr: p.LocalAddr})
	return ctx, s
}

func (s *rpcStats) handle(e stats.RPCStats) {
	for _, h := range s.handlers {
		h.HandleRPC(s.ctx, e)
	}
}

func (s *rpcStats) inPayload(m any) {
	if s != nil {
		n := proto.Size(m.(proto.Message))
		s.handle(&stats.InPayload{Payload: m, Length: n, CompressedLength: n, WireLength: n, RecvTime: time.Now()})
	}
}

func (s *rpcStats) outPayload(m any) {
	if s != nil {
		n := proto.Size(m.(proto.Message))
		s.handle(&stats.OutPayload{Payload: m, Length: n, CompressedLength: n, WireLength: n, SentTime: time.Now()})
	}
}

func (s *rpcStats) outHeader(md metadata.MD) {
	if s != nil {
		s.handle(&stats.OutHeader{Header: md.Copy(), FullMethod: s.method, RemoteAddr: s.peer.Addr, LocalAddr: s.peer.LocalAddr})
	}
}

func (s *rpcStats) end(trailer metadata.MD, err error) {
	if s != nil {
		s.handle(&stats.OutTrailer{Trailer: trailer.Copy()})
		s.handle(&stats.End{BeginTime: s.begin, EndTime: time.Now(), Trailer: trailer.Copy(), Error: err})
	}
}
