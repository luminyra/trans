package rest

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/stats"
)

// Instrumentation observes a [Server]'s transports. Each hook is optional.
// github.com/luminyra/obs/oteltrans builds one for OpenTelemetry.
type Instrumentation struct {
	// HTTP wraps every HTTP request, outside all other HTTP middleware, such
	// as with a handler that starts a span.
	HTTP func(http.Handler) http.Handler
	// StatsHandlers observe every RPC, native or from the gateway.
	StatsHandlers []stats.Handler
	// Propagate is the gateway's [Options.Propagate].
	Propagate func(context.Context, rpc.MetadataCarrier)
	// Route is the gateway's [Options.Route].
	Route func(r *http.Request, template string)
}

// ServerOptions configure a [Server]. An HTTP request passes, outermost
// first, through TrustedProxies, the /livez and /readyz probes,
// Instrumentation.HTTP and HTTPMiddleware, and then reaches the route in
// Handlers that matches it, or else WrapGateway and the gateway. An RPC,
// native or from the gateway, passes through panic recovery, Deadline and
// Middleware.
type ServerOptions struct {
	// GRPCAddr and HTTPAddr are the listen addresses, such as ":9090" and
	// ":8080". Use ":0" for a free port and read it after Start.
	GRPCAddr, HTTPAddr string
	// Logger receives recovered handler panics. Nil means slog.Default.
	Logger *slog.Logger
	// Translator, when set, answers every error in the language of its
	// request, native RPCs and HTTP alike: it is the server's
	// rpc.Options.Translator, and [trans.Localize] with it wraps every HTTP
	// request.
	Translator trans.Translator

	// Deadline bounds every RPC, native or from the gateway. The zero
	// value gives unary calls without a deadline 10 seconds and caps every
	// call at a minute; see [mw.Deadline].
	Deadline mw.DeadlineConfig
	// Middleware runs on every RPC, the first outermost, after panic
	// recovery and the deadline and before request validation.
	Middleware []mw.Server
	// Gateway configures the HTTP/JSON gateway. The server sets its RPC,
	// Propagate and Route fields: the gateway shares the server's
	// interceptors, and Instrumentation supplies the other two. NewServer
	// panics if they are set here.
	Gateway Options
	// WrapGateway wraps the gateway alone, such as with a cross-origin
	// policy. Health checks and Handlers are not wrapped.
	WrapGateway func(http.Handler) http.Handler
	// Handlers serve more routes beside the gateway, keyed by
	// [http.ServeMux] pattern, such as "GET /.well-known/jwks.json".
	Handlers map[string]http.Handler
	// Ready answers GET /readyz. Nil answers 200 while the server is
	// ready, as SetReady last said, and 503 otherwise. GET /livez always
	// answers 200. Both health checks bypass HTTPMiddleware and
	// Instrumentation.HTTP, so probes leave no access log records or spans.
	Ready http.Handler
	// HTTPMiddleware wraps every other HTTP request, the first outermost,
	// inside Instrumentation.HTTP, such as an access log that should see
	// the request's span.
	HTTPMiddleware []func(http.Handler) http.Handler
	// Instrumentation observes both transports.
	Instrumentation Instrumentation
	// TrustedProxies are the reverse proxies whose X-Forwarded-For names
	// the client, as [trans.TrustProxies] reads it. The client's address
	// then becomes each request's RemoteAddr, before any middleware, and
	// the peer address of the RPCs the gateway makes for it.
	TrustedProxies []netip.Prefix
	// ReadHeaderTimeout bounds reading HTTP request headers. Zero means 5
	// seconds.
	ReadHeaderTimeout time.Duration
	// IdleTimeout bounds how long a keep-alive HTTP connection waits for
	// its next request. Zero means 2 minutes.
	IdleTimeout time.Duration
	// MaxHeaderBytes limits the size of HTTP/1 request headers, and the
	// header list that HTTP/2 advertises. Zero means
	// http.DefaultMaxHeaderBytes, 1 MiB.
	MaxHeaderBytes int

	// GRPCTLS makes the gRPC listener serve TLS, such as mutual TLS with a
	// github.com/luminyra/seal/workload Identity's ServerTLS. Nil serves
	// plain gRPC. Calls through the gateway stay in process.
	GRPCTLS *tls.Config
	// TLSConfig makes the HTTP listener serve TLS. It needs Certificates,
	// GetCertificate or GetConfigForClient; GetCertificate replaces
	// certificates without a restart. The server adds "h2" and "http/1.1"
	// to NextProtos as Protocols allows, so HTTP/2 is negotiated with ALPN.
	// Nil serves plain HTTP.
	TLSConfig *tls.Config
	// Protocols selects the HTTP versions served. Nil serves HTTP/1 and,
	// with TLSConfig, HTTP/2. Add UnencryptedHTTP2 to accept HTTP/2 without
	// TLS (h2c with prior knowledge), as a gRPC-Web or HTTP/2 load balancer
	// in front of the server may use.
	Protocols *http.Protocols
	// HTTP2 tunes HTTP/2 connections, such as MaxConcurrentStreams,
	// MaxReceiveBufferPerStream or PingTimeout. Nil uses the net/http
	// defaults.
	HTTP2 *http.HTTP2Config
}

// Server serves gRPC services natively and as HTTP/JSON through a
// [Gateway], next to health checks, from one set of options. Register the
// services on Gateway before Start.
//
// Server has the methods of github.com/luminyra/srv's Endpoint, with Close
// and SetReady, so an srv.App runs it with srv.Serve: it starts both
// listeners, publishes readiness to gRPC health and /readyz, and on
// shutdown drains the gateway and HTTP before gRPC.
type Server struct {
	gateway  *Gateway
	endpoint *rpc.Endpoint
	http     *http.Server
	httpAddr string
	ready    atomic.Bool

	mu       sync.Mutex
	listener net.Listener // HTTP, after Start
	httpDone chan struct{}
	httpErr  error
}

// NewServer builds a server without listening. It panics if opts.Gateway
// sets a field that the server sets.
func NewServer(opts ServerOptions) *Server {
	if !reflect.ValueOf(opts.Gateway.RPC).IsZero() || opts.Gateway.Propagate != nil || opts.Gateway.Route != nil {
		panic("rest: ServerOptions.Gateway must leave RPC, Propagate and Route to the server; use Middleware and Instrumentation")
	}
	ins := opts.Instrumentation
	chain := append([]mw.Server{mw.Recover(opts.Logger), mw.Deadline(opts.Deadline)}, opts.Middleware...)
	unary, streams := mw.ServerChain(chain...)
	endpoint := rpc.NewEndpoint(opts.GRPCAddr, rpc.Options{
		UnaryInterceptors: unary, StreamInterceptors: streams, StatsHandlers: slices.Clone(ins.StatsHandlers),
		Logger: opts.Logger, Translator: opts.Translator,
	}, grpcCredentials(opts.GRPCTLS)...)
	gwOpts := opts.Gateway
	gwOpts.Propagate, gwOpts.Route = ins.Propagate, ins.Route
	s := &Server{gateway: Mount(endpoint, gwOpts), endpoint: endpoint, httpAddr: opts.HTTPAddr, httpDone: make(chan struct{})}

	mux := http.NewServeMux()
	for pattern, h := range opts.Handlers {
		mux.Handle(pattern, h)
	}
	var gateway http.Handler = s.gateway
	if opts.WrapGateway != nil {
		gateway = opts.WrapGateway(gateway)
	}
	mux.Handle("/", gateway)

	var handler http.Handler = mux
	for _, m := range slices.Backward(opts.HTTPMiddleware) {
		handler = m(handler)
	}
	if ins.HTTP != nil {
		handler = ins.HTTP(handler)
	}
	ready := opts.Ready
	if ready == nil {
		ready = http.HandlerFunc(s.serveReady)
	}
	handler = trans.Localize(opts.Translator)(handler)
	handler = withProbes(handler, ready)
	handler = trans.TrustProxies(opts.TrustedProxies...)(handler)
	timeout := opts.ReadHeaderTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	idle := opts.IdleTimeout
	if idle <= 0 {
		idle = 2 * time.Minute
	}
	s.http = &http.Server{
		Handler: handler, ReadHeaderTimeout: timeout, IdleTimeout: idle,
		MaxHeaderBytes: opts.MaxHeaderBytes, TLSConfig: opts.TLSConfig,
		Protocols: opts.Protocols, HTTP2: opts.HTTP2,
	}
	return s
}

// withProbes answers GET /livez and GET /readyz itself and passes every
// other request to next.
func withProbes(next, ready http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method != http.MethodGet && r.Method != http.MethodHead:
		case r.URL.Path == "/livez":
			_, _ = w.Write([]byte("ok"))
			return
		case r.URL.Path == "/readyz":
			ready.ServeHTTP(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Gateway returns the gateway to register services on. Generated
// Register...Trans functions take it.
func (s *Server) Gateway() *Gateway { return s.gateway }

func (s *Server) serveReady(w http.ResponseWriter, _ *http.Request) {
	if s.ready.Load() {
		_, _ = w.Write([]byte("ok"))
		return
	}
	http.Error(w, "not ready", http.StatusServiceUnavailable)
}

// Start listens on both addresses and serves in the background. If the
// HTTP listener fails, the gRPC one is closed again. It fails without
// listening when ServerOptions.TLSConfig has no way to find a certificate.
func (s *Server) Start(ctx context.Context) error {
	if c := s.http.TLSConfig; c != nil && len(c.Certificates) == 0 && c.GetCertificate == nil && c.GetConfigForClient == nil {
		return errors.New("rest: TLSConfig requires Certificates, GetCertificate or GetConfigForClient")
	}
	if err := s.endpoint.Start(ctx); err != nil {
		return err
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", s.httpAddr)
	if err != nil {
		_ = s.endpoint.Close()
		return err
	}
	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()
	go func() {
		defer close(s.httpDone)
		serve := s.http.Serve
		if s.http.TLSConfig != nil {
			// ServeTLS clones TLSConfig and adds the ALPN protocols.
			serve = func(ln net.Listener) error { return s.http.ServeTLS(ln, "", "") }
		}
		if err := serve(ln); !errors.Is(err, http.ErrServerClosed) {
			s.httpErr = err
		}
	}()
	return nil
}

// Wait blocks until both transports stop serving; call it after Start. It
// returns nil after Shutdown or Close. When one of them stops on its own,
// Wait closes the other and returns the failure.
func (s *Server) Wait() error {
	if s.HTTPAddr() == nil {
		return errors.New("rest: server has not started")
	}
	grpcDone := make(chan error, 1)
	go func() { grpcDone <- s.endpoint.Wait() }()
	select {
	case err := <-grpcDone:
		// Shutdown stops gRPC last, so gRPC stopping first means Close or
		// a failure: HTTP must not outlive it.
		_ = s.http.Close()
		<-s.httpDone
		return errors.Join(err, s.httpErr)
	case <-s.httpDone:
		if s.httpErr != nil {
			_ = s.endpoint.Close()
		}
		return errors.Join(s.httpErr, <-grpcDone)
	}
}

// Shutdown stops accepting work and waits for the work in progress, until
// ctx ends: first the gateway and HTTP, together, then gRPC.
func (s *Server) Shutdown(ctx context.Context) error {
	var gatewayErr, httpErr error
	var wg sync.WaitGroup
	wg.Go(func() { gatewayErr = s.gateway.Shutdown(ctx) })
	wg.Go(func() { httpErr = s.http.Shutdown(ctx) })
	wg.Wait()
	return errors.Join(gatewayErr, httpErr, s.endpoint.Shutdown(ctx))
}

// Close stops both transports at once.
func (s *Server) Close() error {
	return errors.Join(s.http.Close(), s.endpoint.Close())
}

// SetReady publishes readiness to gRPC health checks and, unless
// ServerOptions.Ready replaces it, to GET /readyz.
func (s *Server) SetReady(ready bool) {
	s.ready.Store(ready)
	s.endpoint.SetReady(ready)
}

// GRPCAddr returns the bound gRPC address after Start, or nil.
func (s *Server) GRPCAddr() net.Addr { return s.endpoint.Addr() }

// HTTPAddr returns the bound HTTP address after Start, or nil.
func (s *Server) HTTPAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return nil
	}
	return s.listener.Addr()
}

// grpcCredentials returns the server option that serves TLS with cfg, if any.
func grpcCredentials(cfg *tls.Config) []grpc.ServerOption {
	if cfg == nil {
		return nil
	}
	return []grpc.ServerOption{grpc.Creds(credentials.NewTLS(cfg))}
}
