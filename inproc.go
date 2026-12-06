package trans

import (
	"context"
	"io"
	"maps"
	"net"
	"slices"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// localConn calls services registered through the Gateway in the same
// process. It implements grpc.ClientConnInterface, so generated clients use
// it unchanged, but messages are copied instead of serialized and no socket,
// HTTP/2 framing or protobuf encoding is involved.
//
// Calls run what NewEndpoint installs, the error filter and panic recovery,
// then Options.UnaryInterceptors or Options.StreamInterceptors, and report
// to Options.StatsHandlers. Other server options, such as size limits,
// keepalive and compression, apply only to network calls.
type localConn struct {
	methods atomic.Pointer[map[string]localMethod]
	unary   grpc.UnaryServerInterceptor
	stream  grpc.StreamServerInterceptor
	stats   []stats.Handler
}

type localMethod struct {
	impl   any
	unary  grpc.MethodHandler
	stream *grpc.StreamDesc
}

func newLocalConn(opts Options) *localConn {
	c := &localConn{
		unary:  chainUnary(append([]grpc.UnaryServerInterceptor{publicUnary, recoverUnary}, opts.UnaryInterceptors...)),
		stream: chainStream(append([]grpc.StreamServerInterceptor{publicStream, recoverStream}, opts.StreamInterceptors...)),
		stats:  opts.StatsHandlers,
	}
	c.methods.Store(&map[string]localMethod{})
	return c
}

// add publishes a service's methods. Register serializes calls to add.
func (c *localConn) add(desc *grpc.ServiceDesc, impl any) {
	next := make(map[string]localMethod, len(*c.methods.Load())+len(desc.Methods)+len(desc.Streams))
	maps.Copy(next, *c.methods.Load())
	prefix := "/" + desc.ServiceName + "/"
	for _, m := range desc.Methods {
		next[prefix+m.MethodName] = localMethod{impl: impl, unary: m.Handler}
	}
	for i := range desc.Streams {
		next[prefix+desc.Streams[i].StreamName] = localMethod{impl: impl, stream: &desc.Streams[i]}
	}
	c.methods.Store(&next)
}

// recordingRegistrar registers a service on the gRPC server, if any, and
// records it for in-process calls.
type recordingRegistrar struct {
	server *grpc.Server
	local  *localConn
}

func (r recordingRegistrar) RegisterService(desc *grpc.ServiceDesc, impl any) {
	if r.server != nil {
		r.server.RegisterService(desc, impl)
	}
	r.local.add(desc, impl)
}

// Invoke runs a unary method in-process.
func (c *localConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	m, ok := (*c.methods.Load())[method]
	if !ok || m.unary == nil {
		return status.Errorf(codes.Unimplemented, "unknown method %s", method)
	}
	if err := ctx.Err(); err != nil {
		return contextStatus(ctx)
	}
	var result unaryResult
	req := args.(proto.Message)
	if ctx.Done() == nil {
		result = c.invokeUnary(ctx, method, m, req)
	} else {
		// The caller may reuse its request as soon as cancellation wins,
		// even if the server has not decoded the message yet.
		req = proto.Clone(req)
		done := make(chan unaryResult, 1)
		go func() { done <- c.invokeUnary(ctx, method, m, req) }()
		select {
		case result = <-done:
		case <-ctx.Done():
			return contextStatus(ctx)
		}
	}
	applyCallOptions(opts, result.header, result.trailer)
	if result.err != nil {
		return result.err
	}
	dst := reply.(proto.Message)
	proto.Reset(dst)
	proto.Merge(dst, result.out)
	return nil
}

type unaryResult struct {
	out             proto.Message
	header, trailer metadata.MD
	err             error
}

func (c *localConn) invokeUnary(ctx context.Context, method string, m localMethod, request proto.Message) unaryResult {
	transport := &localTransport{method: method}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // Like a network RPC, the server context ends with the call.
	ctx, rs := startStats(serverContext(ctx, transport), c.stats, method, false, false)
	resp, err := m.unary(m.impl, ctx, func(in any) error {
		proto.Merge(in.(proto.Message), request)
		rs.inPayload(in)
		return nil
	}, c.unary)
	header, trailer := transport.metadata()
	out, ok := resp.(proto.Message)
	if err == nil && (!ok || !out.ProtoReflect().IsValid()) {
		err = status.Error(codes.Internal, "grpc: handler returned a nil response")
	}
	if err == nil && ctx.Err() != nil {
		err = contextStatus(ctx)
	}
	if err == nil {
		rs.outHeader(header)
		rs.outPayload(out)
	}
	rs.end(trailer, err)
	return unaryResult{out: out, header: header, trailer: trailer, err: err}
}

// NewStream starts a streaming method in-process. The handler runs in its own
// goroutine and ends when it returns or the call's context is canceled.
func (c *localConn) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	m, ok := (*c.methods.Load())[method]
	if !ok || m.stream == nil {
		return nil, status.Errorf(codes.Unimplemented, "unknown method %s", method)
	}
	serverCtx, cancel := context.WithCancel(ctx)
	s := &localStream{
		clientCtx:   ctx,
		opts:        opts,
		toServer:    make(chan proto.Message),
		serverAck:   make(chan struct{}, 1),
		sendClosed:  make(chan struct{}),
		headerReady: make(chan struct{}),
		done:        make(chan struct{}),
	}
	if m.stream.ServerStreams {
		s.toClient = make(chan proto.Message)
		s.clientAck = make(chan struct{}, 1)
	}
	s.transport.method = method
	s.serverCtx, s.stats = startStats(serverContext(serverCtx, s), c.stats, method, m.stream.ClientStreams, m.stream.ServerStreams)
	info := &grpc.StreamServerInfo{FullMethod: method, IsClientStream: m.stream.ClientStreams, IsServerStream: m.stream.ServerStreams}
	go func() {
		defer cancel()
		s.finish(c.stream(m.impl, (*localServerStream)(s), info, m.stream.Handler))
	}()
	return s, nil
}

// serverContext gives the handler what a network server would: the caller's
// metadata as incoming metadata, no outgoing metadata, a peer and a
// transport stream for grpc.SetHeader and grpc.SetTrailer.
func serverContext(ctx context.Context, ts grpc.ServerTransportStream) context.Context {
	md, _ := metadata.FromOutgoingContext(ctx)
	ctx = metadata.NewIncomingContext(ctx, md)
	ctx = metadata.NewOutgoingContext(ctx, nil)
	ctx = peer.NewContext(ctx, &localPeer)
	return grpc.NewContextWithServerTransportStream(ctx, ts)
}

// LocalAddr is the peer address of in-process calls.
type LocalAddr struct{}

// Network returns "inprocess".
func (LocalAddr) Network() string { return "inprocess" }

// String returns "inprocess".
func (LocalAddr) String() string { return "inprocess" }

var localPeer = peer.Peer{Addr: LocalAddr{}, LocalAddr: LocalAddr{}}

var _ net.Addr = LocalAddr{}

func applyCallOptions(opts []grpc.CallOption, header, trailer metadata.MD) {
	for _, o := range opts {
		switch o := o.(type) {
		case grpc.HeaderCallOption:
			*o.HeaderAddr = header
		case grpc.TrailerCallOption:
			*o.TrailerAddr = trailer
		case grpc.PeerCallOption:
			*o.PeerAddr = localPeer
		}
	}
}

// localTransport collects the header and trailer a handler sets.
type localTransport struct {
	method          string
	mu              sync.Mutex
	header, trailer metadata.MD
	headerSent      bool
}

func (t *localTransport) Method() string { return t.method }

func (t *localTransport) SetHeader(md metadata.MD) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.headerSent {
		return status.Error(codes.Internal, "transport: the stream is done or SendHeader was already called")
	}
	t.header = metadata.Join(t.header, md)
	return nil
}

func (t *localTransport) SendHeader(md metadata.MD) error {
	if err := t.SetHeader(md); err != nil {
		return err
	}
	t.mu.Lock()
	t.headerSent = true
	t.mu.Unlock()
	return nil
}

func (t *localTransport) SetTrailer(md metadata.MD) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.trailer = metadata.Join(t.trailer, md)
	return nil
}

func (t *localTransport) metadata() (header, trailer metadata.MD) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.headerSent = true
	return t.header, t.trailer
}

// localStream is the client side of an in-process stream. Messages pass
// through unbuffered channels, and the receiver copies each message before
// acknowledging it, so a sender may reuse its message once SendMsg returns
// and each streaming message is copied exactly once. Client-streaming RPCs
// hold their single response until the handler's final status is known.
type localStream struct {
	transport localTransport
	clientCtx context.Context
	serverCtx context.Context
	opts      []grpc.CallOption

	toServer, toClient   chan proto.Message
	serverAck, clientAck chan struct{}
	sendClosed           chan struct{}
	closeSend            sync.Once
	headerReady          chan struct{}
	readyOnce            sync.Once
	done                 chan struct{}
	err                  error         // set before done closes
	finalResponse        proto.Message // written by SendMsg, consumed after done closes
	stats                *rpcStats
}

func (s *localStream) Method() string                  { return s.transport.Method() }
func (s *localStream) SetHeader(md metadata.MD) error  { return s.transport.SetHeader(md) }
func (s *localStream) SetTrailer(md metadata.MD) error { return s.transport.SetTrailer(md) }
func (s *localStream) SendHeader(md metadata.MD) error {
	if err := s.transport.SendHeader(md); err != nil {
		return err
	}
	s.markHeaderReady()
	return nil
}

func (s *localStream) markHeaderReady() {
	s.readyOnce.Do(func() {
		s.transport.mu.Lock()
		s.transport.headerSent = true
		header := s.transport.header
		s.transport.mu.Unlock()
		s.stats.outHeader(header)
		applyCallOptions(onlyHeader(s.opts), header, nil)
		close(s.headerReady)
	})
}

func onlyHeader(opts []grpc.CallOption) []grpc.CallOption {
	var header []grpc.CallOption
	for _, o := range opts {
		if _, ok := o.(grpc.HeaderCallOption); ok {
			header = append(header, o)
		}
	}
	return header
}

func (s *localStream) finish(err error) {
	s.markHeaderReady()
	_, trailer := s.transport.metadata()
	s.stats.end(trailer, err)
	for _, o := range s.opts {
		if o, ok := o.(grpc.TrailerCallOption); ok {
			*o.TrailerAddr = trailer
		}
	}
	s.err = err
	close(s.done)
}

func contextStatus(ctx context.Context) error {
	return status.FromContextError(ctx.Err()).Err()
}

// Header waits for the server's header or the end of the stream.
func (s *localStream) Header() (metadata.MD, error) {
	select {
	case <-s.headerReady:
	case <-s.clientCtx.Done():
		return nil, contextStatus(s.clientCtx)
	}
	s.transport.mu.Lock()
	defer s.transport.mu.Unlock()
	return s.transport.header.Copy(), nil
}

// Trailer returns the server's trailer once RecvMsg has reported the end of the stream.
func (s *localStream) Trailer() metadata.MD {
	select {
	case <-s.done:
		s.transport.mu.Lock()
		defer s.transport.mu.Unlock()
		return s.transport.trailer.Copy()
	default:
		return nil
	}
}

func (s *localStream) Context() context.Context { return s.clientCtx }

// CloseSend ends the client's messages; the server's RecvMsg reports io.EOF.
func (s *localStream) CloseSend() error {
	s.closeSend.Do(func() { close(s.sendClosed) })
	return nil
}

// SendMsg hands a message to the server. Like gRPC, it reports io.EOF once
// the server has finished; RecvMsg then returns the final status.
func (s *localStream) SendMsg(m any) error {
	select {
	case <-s.sendClosed:
		return status.Error(codes.Internal, "SendMsg called after CloseSend")
	default:
	}
	select {
	case s.toServer <- m.(proto.Message):
		<-s.serverAck // The server copies the message before acknowledging it.
		return nil
	case <-s.done:
		return io.EOF
	case <-s.clientCtx.Done():
		return contextStatus(s.clientCtx)
	}
}

// RecvMsg copies the next server message into m. At the end of the stream it
// returns io.EOF, or the status the server returned.
func (s *localStream) RecvMsg(m any) error {
	select {
	case msg := <-s.toClient:
		dst := m.(proto.Message)
		proto.Reset(dst)
		proto.Merge(dst, msg)
		s.clientAck <- struct{}{}
		return nil
	case <-s.done:
		if s.err != nil {
			return s.err
		}
		if s.finalResponse != nil {
			dst := m.(proto.Message)
			proto.Reset(dst)
			proto.Merge(dst, s.finalResponse)
			s.finalResponse = nil
			return nil
		}
		return io.EOF
	case <-s.clientCtx.Done():
		return contextStatus(s.clientCtx)
	}
}

// localServerStream is the handler's view of a localStream.
type localServerStream localStream

func (s *localServerStream) stream() *localStream            { return (*localStream)(s) }
func (s *localServerStream) Context() context.Context        { return s.serverCtx }
func (s *localServerStream) SetHeader(md metadata.MD) error  { return s.stream().SetHeader(md) }
func (s *localServerStream) SendHeader(md metadata.MD) error { return s.stream().SendHeader(md) }
func (s *localServerStream) SetTrailer(md metadata.MD)       { _ = s.stream().SetTrailer(md) }
func (s *localServerStream) Method() string                  { return s.transport.method }

func (s *localServerStream) SendMsg(m any) error {
	s.stream().markHeaderReady()
	if s.toClient == nil {
		if err := s.serverCtx.Err(); err != nil {
			return contextStatus(s.serverCtx)
		}
		if s.finalResponse != nil {
			return status.Error(codes.Internal, "grpc: client-streaming handler sent multiple responses")
		}
		s.finalResponse = proto.Clone(m.(proto.Message))
		s.stats.outPayload(m)
		return nil
	}
	select {
	case s.toClient <- m.(proto.Message):
		<-s.clientAck
		s.stats.outPayload(m)
		return nil
	case <-s.serverCtx.Done():
		return contextStatus(s.serverCtx)
	}
}

func (s *localServerStream) RecvMsg(m any) error {
	select {
	case msg := <-s.toServer:
		dst := m.(proto.Message)
		proto.Reset(dst) // A gRPC codec also replaces the whole message.
		proto.Merge(dst, msg)
		s.serverAck <- struct{}{}
		s.stats.inPayload(dst)
		return nil
	case <-s.sendClosed:
		return io.EOF
	case <-s.serverCtx.Done():
		return contextStatus(s.serverCtx)
	}
}

func chainUnary(interceptors []grpc.UnaryServerInterceptor) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		next := handler
		for _, interceptor := range slices.Backward(interceptors) {
			inner := next
			next = func(ctx context.Context, req any) (any, error) { return interceptor(ctx, req, info, inner) }
		}
		return next(ctx, req)
	}
}

func chainStream(interceptors []grpc.StreamServerInterceptor) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		next := handler
		for _, interceptor := range slices.Backward(interceptors) {
			inner := next
			next = func(srv any, ss grpc.ServerStream) error { return interceptor(srv, ss, info, inner) }
		}
		return next(srv, ss)
	}
}
