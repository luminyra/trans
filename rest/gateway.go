package rest

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/http"
	"net/netip"
	"net/textproto"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/coll"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/inproc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// WebSocketStream connects WebSocket text messages to a bidirectional RPC.
// CloseSend ends input while Recv continues to deliver responses. It is the
// same type as ws.Stream.
type WebSocketStream = interface {
	Send([]byte) error
	Recv() ([]byte, error)
	CloseSend() error
}

// Emitter sends one Server-Sent Event with an optional event ID. It is the
// same type as sse.Emitter.
type Emitter = func(id string, data []byte) error

// SSEServer runs one event subscription per request, such as
// github.com/luminyra/trans/sse.Server. run sends the events; onError writes
// an error that occurs before the response starts.
type SSEServer interface {
	Serve(w http.ResponseWriter, r *http.Request, run func(context.Context, Emitter) error, onError func(http.ResponseWriter, *http.Request, error))
}

// WebSocketServer upgrades browser connections and bridges them to an RPC
// stream, such as github.com/luminyra/trans/ws.Server. onError writes a
// rejected handshake.
type WebSocketServer interface {
	Serve(w http.ResponseWriter, r *http.Request, open func(context.Context) (WebSocketStream, error), onError func(http.ResponseWriter, *http.Request, error))
}

// Options configures a gateway.
type Options struct {
	// RPC holds the interceptors and stats handlers for in-process calls.
	// Its Logger also records the errors the gateway answers with; see
	// [Gateway.WriteError]. Mount replaces it with the endpoint's options.
	RPC rpc.Options

	// Conn is the connection browser bindings call through, for example to
	// reach a server in another process. Leave it nil to call the registered
	// implementations in the same process, without a socket or protobuf
	// encoding.
	Conn grpc.ClientConnInterface

	// SSE serves event subscriptions. Leave it unset to disable SSE bindings.
	SSE SSEServer
	// WebSocket serves bidirectional sessions. Leave it unset to disable WebSocket bindings.
	WebSocket WebSocketServer
	// MaxRequestBytes limits the request body for Unary and ServerStream,
	// and each JSON message for ClientStream. Exceeding it returns HTTP 413.
	// Zero uses 4 MiB. A negative value removes this gateway limit.
	// Raw client-streaming uploads use chunks of up to 64 KiB regardless of this setting.
	MaxRequestBytes int64
	// UnaryTimeout bounds each Unary call, including reading its request
	// body. A Grpc-Timeout request header may shorten it; a zero header
	// expires at once. Zero leaves calls bounded by the browser connection
	// and any Grpc-Timeout header.
	UnaryTimeout time.Duration
	// BodyReadTimeout bounds single-body reads without a call deadline. Defaults to 30s.
	BodyReadTimeout time.Duration
	// ResponseWriteTimeout bounds complete responses without a live call deadline. Defaults to 10s.
	ResponseWriteTimeout time.Duration
	// CrossOrigin rejects cross-origin browser requests with unsafe methods,
	// such as a form POST from another site, with HTTP 403 before they are
	// routed. Nil uses the zero http.CrossOriginProtection, which trusts no
	// other origin; supply one to add trusted origins or bypass patterns.
	CrossOrigin *http.CrossOriginProtection
	// AllowCrossOrigin turns the CrossOrigin check off, for gateways that
	// authenticate every request with a header browsers do not send on
	// their own, such as a bearer token.
	AllowCrossOrigin bool

	// ForwardHeaders lists additional request headers forwarded to the RPC
	// as metadata, alongside Authorization, W3C Trace Context and
	// Accept-Language.
	// Register rejects reserved and connection-level headers.
	ForwardHeaders []string
	// ResponseHeaders lists the response metadata keys that Unary,
	// ServerStream and ClientStream bindings copy to the HTTP response,
	// such as "location", "etag" or "set-cookie". A handler sets them with
	// grpc.SetHeader, or grpc.SetTrailer on an error. Metadata not listed
	// never reaches the browser. Nil copies none. New rejects reserved,
	// connection-level and framing headers, such as grpc-* keys, binary
	// -bin keys, Content-Type and Content-Length; Register reports it.
	ResponseHeaders []string
	// Propagate writes the trace context of the HTTP request's context into
	// the RPC's metadata, so the RPC continues from the span that HTTP
	// instrumentation started instead of from the incoming traceparent.
	// When it writes any key, the forwarded Traceparent and Tracestate
	// headers are dropped. Inject with the propagator your HTTP
	// instrumentation uses; with github.com/luminyra/obs/telemetry:
	//
	//	Propagate: func(ctx context.Context, md rpc.MetadataCarrier) {
	//		ins.Propagator().Inject(ctx, md)
	//	}
	//
	// otel.GetTextMapPropagator() injects nothing unless the application
	// sets the global propagator.
	//
	// Nil forwards the incoming trace headers unchanged.
	Propagate func(context.Context, rpc.MetadataCarrier)

	// Route, when set, is called with each request that matches a binding
	// and the binding's path template, such as "/v1/orders/{id}", before
	// the binding handles it. Use it to name HTTP spans and metrics after
	// the route rather than the prefix the gateway is mounted under; with
	// github.com/luminyra/obs/telemetry, pass telemetry.SetHTTPRoute.
	Route func(r *http.Request, template string)

	// GRPCWeb serves gRPC-Web, application/grpc-web and
	// application/grpc-web-text, at /package.Service/Method for the
	// registered services that the gateway reaches through a connection:
	// those from [DynamicService], and every service when Conn is set. The
	// gateway forwards each message as its wire bytes, without decoding it,
	// and writes the status in a trailer frame at the end of the body, so
	// unary and server-streaming calls work over HTTP/1.1 and HTTP/2.
	// ForwardHeaders, ResponseHeaders, MaxRequestBytes, UnaryTimeout,
	// CrossOrigin and Shutdown apply as they do to HTTP bindings.
	// Services that run in-process answer Unimplemented.
	GRPCWeb bool

	// ErrorBody returns the JSON body for an error that ends a browser request
	// before its response starts: routing, request binding, unary RPC
	// errors, SSE errors before the first event and rejected WebSocket
	// handshakes. The gateway encodes the returned value as JSON with
	// e.Status, which the function may change. A nil function or result
	// writes RFC 9457 problem details. If gRPC details cannot be encoded,
	// the callback still receives the mapped status, code and message,
	// and the default problem response is a generic 500.
	ErrorBody func(r *http.Request, e *trans.Problem) any
}

const defaultMaxRequestBytes = 4 << 20

func (o Options) maxRequestBytes() int64 {
	if o.MaxRequestBytes == 0 {
		return defaultMaxRequestBytes
	}
	return o.MaxRequestBytes
}

// Service describes the native installer and browser bindings for one gRPC service.
type Service struct {
	// Name is the fully qualified protobuf service name.
	Name string
	// Install registers Name on the supplied registrar after all checks pass.
	// A gateway that calls a remote server through Options.Conn and has no
	// local gRPC server does not need it.
	Install func(grpc.ServiceRegistrar)
	// Bindings are the browser routes installed with the native service.
	Bindings []Binding

	conn    grpc.ClientConnInterface // set by DynamicService
	methods map[string]bool          // the methods of a DynamicService: true for unary
}

// serviceConn is how gRPC-Web requests reach a registered service.
type serviceConn struct {
	conn    grpc.ClientConnInterface // nil when the service runs in-process
	methods map[string]bool          // the known methods, true for unary; nil when unknown
}

// serviceConn returns how gRPC-Web requests reach s.
func (g *Gateway) serviceConn(s Service) serviceConn {
	if s.conn != nil {
		return serviceConn{conn: s.conn, methods: s.methods}
	}
	return serviceConn{conn: g.conn}
}

// Gateway registers gRPC services and serves their browser routes.
// Register services before starting the native gRPC server.
type Gateway struct {
	server *grpc.Server // may be nil
	conn   grpc.ClientConnInterface
	local  *inproc.Conn // set when conn is nil
	opts   Options
	err    error // an invalid option, reported by Register

	crossOrigin *http.CrossOriginProtection // nil when Options.AllowCrossOrigin is set
	forward     []forwardKey                // forwarded headers, defaults first
	respond     []forwardKey                // response headers copied from metadata

	mu       sync.Mutex      // serializes Register, Replace, ReplaceAll and Remove
	services map[string]bool // true for the services that Replace manages
	table    atomic.Pointer[routeTable]

	requestMu sync.Mutex
	active    int           // admitted requests still inside ServeHTTP
	drained   chan struct{} // created when shutdown starts, closed when active reaches zero

	closing    context.Context // canceled by Shutdown to end HTTP server streams
	endStreams context.CancelFunc
}

// New creates a gateway that registers services on server. Browser
// bindings call the implementations in-process, or through Options.Conn
// when it is set. With an RPC endpoint, use [Mount].
//
// server may be nil: the gateway then serves only browsers, calling the
// implementations in-process, or only fronts the remote server at
// Options.Conn, in which case services need no Install function.
func New(server *grpc.Server, opts Options) *Gateway {
	g := &Gateway{server: server, conn: opts.Conn, opts: opts, services: make(map[string]bool)}
	g.closing, g.endStreams = context.WithCancel(context.Background())
	if !opts.AllowCrossOrigin {
		g.crossOrigin = cmp.Or(opts.CrossOrigin, new(http.CrossOriginProtection))
	}
	g.forward = slices.Clone(defaultForwardKeys)
	for _, h := range opts.ForwardHeaders {
		if err := checkForwardHeader(h); err != nil {
			g.err = err
			break
		}
		g.forward = append(g.forward, newForwardKey(h))
	}
	g.forward = coll.Uniq(g.forward)
	for _, h := range opts.ResponseHeaders {
		if err := checkResponseHeader(h); err != nil {
			g.err = cmp.Or(g.err, err)
			break
		}
		g.respond = append(g.respond, newForwardKey(h))
	}
	g.respond = coll.Uniq(g.respond)
	if c, ok := g.conn.(*grpc.ClientConn); ok && c == nil {
		g.conn = nil // a nil *grpc.ClientConn also means in-process
	}
	if g.conn == nil {
		g.local = inproc.NewConn(opts.RPC)
	}
	return g
}

// Mount creates the gateway on e.Server() and uses e.Options() for in-process
// calls. Call it once per endpoint before registering services. Keep the
// gateway for serving and shutdown. Mount panics if e is nil or already mounted.
func Mount(e *rpc.Endpoint, opts Options) *Gateway {
	if e == nil {
		panic("rest: cannot mount a nil endpoint")
	}
	if !e.ClaimMount() {
		panic("rest: endpoint already mounted")
	}
	opts.RPC = e.Options()
	return New(e.Server(), opts)
}

// Conn returns the connection generated clients use: Options.Conn, or an
// in-process connection to the registered services.
// A nil gateway returns nil, so generated code reaches Register's error.
func (g *Gateway) Conn() grpc.ClientConnInterface {
	switch {
	case g == nil:
		return nil
	case g.conn != nil:
		return g.conn
	default:
		return g.local
	}
}

// Register validates the entire service before installing its routes and native RPCs.
func (g *Gateway) Register(s Service) error {
	if g == nil {
		return errors.New("rest: nil gateway")
	}
	if g.err != nil {
		return g.err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if s.Name == "" {
		return errors.New("rest: service requires a name")
	}
	if s.Install == nil && (g.local != nil || g.server != nil) {
		return fmt.Errorf("rest: service %s requires an installer", s.Name)
	}
	_, installed := g.services[s.Name]
	if g.server != nil {
		_, native := g.server.GetServiceInfo()[s.Name]
		installed = installed || native
	}
	if installed {
		return fmt.Errorf("rest: service %s already registered", s.Name)
	}
	// Build new route entries separately so a later conflict discards the whole batch.
	current := g.table.Load()
	if current == nil {
		current = new(routeTable)
	}
	next, err := g.addBindings(s, current.routes, nil)
	if err != nil {
		return err
	}
	// Install first: if it panics, no route points at a missing service.
	switch {
	case g.local != nil:
		s.Install(recordingRegistrar{server: g.server, local: g.local})
	case g.server != nil:
		s.Install(g.server)
	}
	g.table.Store(current.with(next, map[string]serviceConn{s.Name: g.serviceConn(s)}))
	g.services[s.Name] = false
	return nil
}

// addBindings checks the bindings of s against the installed routes in
// keep and the new routes in next, and returns next with them appended.
func (g *Gateway) addBindings(s Service, keep, next []Binding) ([]Binding, error) {
	for _, b := range s.Bindings {
		switch b.adapter {
		case sseAdapter:
			if g.opts.SSE == nil {
				return nil, fmt.Errorf("rest: %s requires an SSE server", s.Name)
			}
		case webSocketAdapter:
			if g.opts.WebSocket == nil {
				return nil, fmt.Errorf("rest: %s requires a WebSocket server", s.Name)
			}
		}
	}
	for _, b := range s.Bindings {
		if b.err != nil {
			return nil, fmt.Errorf("rest: %s for %s: %w", strings.TrimSpace(b.method+" "+b.path), s.Name, b.err)
		}
		if b.method == "" || b.handle == nil {
			return nil, fmt.Errorf("rest: invalid binding for %s", s.Name)
		}
		for _, group := range [][]Binding{keep, next} {
			for _, other := range group {
				if b.method == other.method && b.pattern.Conflicts(other.pattern) {
					return nil, fmt.Errorf("rest: %s %s for %s conflicts with %s for %s",
						b.method, b.path, s.Name, other.path, other.service)
				}
			}
		}
		b.service = s.Name
		next = append(next, b)
	}
	return next, nil
}

// forwardKey pairs a header's canonical form, the key of http.Header, with
// its metadata key, so that requests look headers up without allocating.
type forwardKey struct{ header, metadata string }

func newForwardKey(name string) forwardKey {
	return forwardKey{header: textproto.CanonicalMIMEHeaderKey(name), metadata: strings.ToLower(name)}
}

var defaultForwardKeys = []forwardKey{
	newForwardKey("Authorization"), newForwardKey("Traceparent"), newForwardKey("Tracestate"),
}

func (g *Gateway) outgoing(ctx context.Context, r *http.Request) context.Context {
	return outgoingContext(ctx, r, g.forward, g.opts.Propagate)
}

// withClientAddr makes the HTTP client the peer of the in-process call that
// the gateway makes for r, when RemoteAddr is an IP address and port.
func withClientAddr(ctx context.Context, r *http.Request) context.Context {
	addr, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil {
		return ctx
	}
	return inproc.WithCaller(ctx, net.TCPAddrFromAddrPort(addr))
}

// recordingRegistrar registers a service on the gRPC server, if any, and
// on the in-process connection.
type recordingRegistrar struct {
	server *grpc.Server
	local  *inproc.Conn
}

func (r recordingRegistrar) RegisterService(desc *grpc.ServiceDesc, impl any) {
	if r.server != nil {
		r.server.RegisterService(desc, impl)
	}
	r.local.RegisterService(desc, impl)
}

func outgoingContext(ctx context.Context, r *http.Request, keys []forwardKey, propagate func(context.Context, rpc.MetadataCarrier)) context.Context {
	ctx = withClientAddr(ctx, r)
	md, _ := metadata.FromOutgoingContext(ctx) // A copy; callers keep their own metadata.
	for _, key := range keys {
		v := r.Header[key.header]
		if len(v) == 0 {
			continue
		}
		if md == nil {
			md = make(metadata.MD, len(keys))
		}
		md[key.metadata] = v
	}
	// The language of the client's messages, for mw.Localize and handlers. A
	// value that metadata cannot carry is left out rather than rejected.
	if v := r.Header["Accept-Language"]; len(v) > 0 && printable(v) {
		if md == nil {
			md = make(metadata.MD, len(keys))
		}
		md["accept-language"] = v
	}
	// HTTP instrumentation may already have started a child of the inbound
	// traceparent. Make that active span the RPC's parent on both transports.
	if propagate != nil {
		carrier := make(rpc.MetadataCarrier)
		propagate(ctx, carrier)
		if len(carrier) > 0 {
			if md == nil {
				md = make(metadata.MD, len(carrier))
			}
			md.Delete("traceparent")
			md.Delete("tracestate") // A propagator omits an empty state.
			maps.Copy(md, carrier)
		}
	}
	if md == nil {
		return ctx // Nothing to forward; cancellation already flows through ctx.
	}
	return metadata.NewOutgoingContext(ctx, md)
}

// printable reports whether gRPC metadata can carry every value.
func printable(values []string) bool {
	for _, v := range values {
		for i := range len(v) {
			if v[i] < 0x20 || v[i] > 0x7e {
				return false
			}
		}
	}
	return true
}

// checkForwardHeader rejects headers that are not valid metadata keys or
// that describe the HTTP connection rather than the request.
func checkForwardHeader(name string) error {
	key := strings.ToLower(name)
	valid := key != ""
	for i := range len(key) {
		c := key[i]
		valid = valid && (c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.')
	}
	switch {
	case !valid:
		return fmt.Errorf("rest: invalid forwarded header %q", name)
	case strings.HasPrefix(key, "grpc-"), strings.HasSuffix(key, "-bin"):
		return fmt.Errorf("rest: reserved forwarded header %q", name)
	}
	switch key {
	case "connection", "keep-alive", "proxy-connection", "te", "transfer-encoding", "upgrade",
		"host", "content-length", "content-type", "cookie", "user-agent":
		return fmt.Errorf("rest: forwarded header %q is not request metadata", name)
	}
	return nil
}

// checkResponseHeader rejects headers that are not valid metadata keys or
// that the gateway or net/http manage.
func checkResponseHeader(name string) error {
	key := strings.ToLower(name)
	valid := key != ""
	for i := range len(key) {
		c := key[i]
		valid = valid && (c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.')
	}
	switch {
	case !valid:
		return fmt.Errorf("rest: invalid response header %q", name)
	case strings.HasPrefix(key, "grpc-"), strings.HasSuffix(key, "-bin"), strings.HasPrefix(key, "proxy-"):
		return fmt.Errorf("rest: reserved response header %q", name)
	}
	switch key {
	case "connection", "keep-alive", "te", "trailer", "transfer-encoding", "upgrade",
		"content-type", "content-length", "content-encoding", "x-content-type-options", "date", "server", "allow":
		return fmt.Errorf("rest: response header %q is managed by the gateway", name)
	}
	return nil
}

// headerOptions returns the call options that collect response metadata
// for ResponseHeaders, or none when no header is listed.
func (g *Gateway) headerOptions(header, trailer *metadata.MD) []grpc.CallOption {
	// Room for one more option, which dynamic bindings append.
	opts := append(make([]grpc.CallOption, 0, 3), grpc.Trailer(trailer))
	if len(g.respond) > 0 {
		opts = append(opts, grpc.Header(header))
	}
	return opts
}

// copyHeaders copies the listed response metadata to the HTTP response.
// Values that an HTTP header cannot carry are dropped.
func (g *Gateway) copyHeaders(w http.ResponseWriter, mds ...metadata.MD) {
	for _, key := range g.respond {
		for _, md := range mds {
			for _, v := range md.Get(key.metadata) {
				if validHeaderValue(v) {
					w.Header().Add(key.header, v)
				}
			}
		}
	}
}

func validHeaderValue(v string) bool {
	for i := range len(v) {
		if c := v[i]; c < 0x20 && c != '\t' || c == 0x7f {
			return false
		}
	}
	return true
}

// Shutdown rejects new browser requests with 503, drains the SSE and
// WebSocket servers, ends HTTP server streams with UNAVAILABLE, and waits
// for requests in progress until ctx expires. It also waits for in-process
// handlers that still run after their client has left.
// It does not stop the gRPC server or the HTTP server that mounts the
// gateway; their owners shut them down afterwards.
func (g *Gateway) Shutdown(ctx context.Context) error {
	g.requestMu.Lock()
	if g.drained == nil {
		g.drained = make(chan struct{})
		if g.active == 0 {
			close(g.drained)
		}
	}
	drained := g.drained
	g.requestMu.Unlock()
	g.endStreams()
	type shutdowner interface{ Shutdown(context.Context) error }
	var servers []shutdowner
	if s, ok := g.opts.SSE.(shutdowner); ok {
		servers = append(servers, s)
	}
	if s, ok := g.opts.WebSocket.(shutdowner); ok {
		servers = append(servers, s)
	}
	var wg sync.WaitGroup
	errList := make([]error, len(servers))
	for i, s := range servers {
		wg.Go(func() { errList[i] = s.Shutdown(ctx) })
	}
	wg.Wait()
	// Check drained first: when the last request finished just as ctx
	// expired, the drain succeeded and Shutdown reports no timeout.
	select {
	case <-drained:
	default:
		select {
		case <-drained:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if g.local != nil {
		if err := g.local.Drain(ctx); err != nil {
			return err
		}
	}
	return errors.Join(errList...)
}
