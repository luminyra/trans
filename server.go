package trans

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Endpoint owns a TCP listener, the gRPC server and the aggregate health service.
// Create one per listener and register services before Start.
//
// An Endpoint starts NOT_SERVING on the aggregate health service: call
// SetReady(true) once the application is ready. Its Start, Wait, SetReady,
// Shutdown and Close methods match github.com/luminyra/srv's Endpoint, so an
// srv app can run it directly.
type Endpoint struct {
	server       *grpc.Server
	opts         Options
	gateway      func() *Gateway
	health       *health.Server
	stopWatches  context.CancelFunc
	address      string
	mu           sync.Mutex
	listener     net.Listener
	serveDone    chan struct{}
	serveErr     error
	stopped      bool
	force        sync.Once
	graceful     sync.Once
	gracefulDone chan struct{}
}

// NewEndpoint creates an endpoint that listens on address. Its server uses
// [Options.ServerOptions]: errors are filtered with PublicError, a panicking
// handler fails only its RPC, and the interceptors and stats handlers in opts
// run. Further server options, such as credentials or message size limits,
// follow; they apply to native calls only.
//
// Register services through [Endpoint.Gateway], which shares opts.
func NewEndpoint(address string, opts Options, extra ...grpc.ServerOption) *Endpoint {
	server := grpc.NewServer(append(opts.ServerOptions(), extra...)...)
	h := health.NewServer()
	h.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	watches, stopWatches := context.WithCancel(context.Background())
	healthpb.RegisterHealthServer(server, endpointHealth{Server: h, watches: watches})
	e := &Endpoint{
		address: address, server: server, opts: opts, health: h, stopWatches: stopWatches,
		gracefulDone: make(chan struct{}),
	}
	e.gateway = sync.OnceValue(func() *Gateway { return NewGateway(e.server, e.opts) })
	return e
}

// Server returns the native gRPC server, for example to register reflection.
// Register services with browser bindings through [Endpoint.Gateway].
func (e *Endpoint) Server() *grpc.Server { return e.server }

// Gateway returns the gateway that registers services on this endpoint's
// server with the endpoint's options. Every call returns the same gateway.
func (e *Endpoint) Gateway() *Gateway { return e.gateway() }

type endpointHealth struct {
	*health.Server
	watches context.Context
}

type healthWatch struct {
	healthpb.Health_WatchServer
	ctx context.Context
}

func (w healthWatch) Context() context.Context { return w.ctx }

// Watch gives health subscriptions the endpoint's drain lifetime. The gRPC
// health server publishes NOT_SERVING on shutdown but keeps watchers open.
func (h endpointHealth) Watch(req *healthpb.HealthCheckRequest, stream healthpb.Health_WatchServer) error {
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	stop := context.AfterFunc(h.watches, cancel)
	defer stop()
	return h.Server.Watch(req, healthWatch{Health_WatchServer: stream, ctx: ctx})
}

// The interceptors filter errors and mark them so the gateway may show their messages.
func publicUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	resp, err := handler(ctx, req)
	return resp, markPublic(err, func(md metadata.MD) { _ = grpc.SetTrailer(ctx, md) })
}
func publicStream(impl any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return markPublic(handler(impl, stream), stream.SetTrailer)
}

func recoverUnary(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	defer func() {
		if p := recover(); p != nil {
			resp, err = nil, handlerPanic(ctx, info.FullMethod, p)
		}
	}()
	return handler(ctx, req)
}

func recoverStream(impl any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = handlerPanic(stream.Context(), info.FullMethod, p)
		}
	}()
	return handler(impl, stream)
}

func handlerPanic(ctx context.Context, method string, p any) error {
	slog.Default().LogAttrs(ctx, slog.LevelError, "grpc handler panic",
		slog.String("method", method), slog.Any("panic", p), slog.String("stack", string(debug.Stack())))
	return status.Error(codes.Internal, http.StatusText(http.StatusInternalServerError))
}

// SetReady publishes the application readiness result on the aggregate gRPC health service.
func (e *Endpoint) SetReady(ready bool) {
	state := healthpb.HealthCheckResponse_NOT_SERVING
	if ready {
		state = healthpb.HealthCheckResponse_SERVING
	}
	e.health.SetServingStatus("", state)
}

// Start binds the socket and waits for the server to enter its accept loop.
// A bind failure permits retry.
func (e *Endpoint) Start(ctx context.Context) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopped || e.listener != nil {
		return errors.New("trans: gRPC endpoint already started or stopped")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", e.address)
	if err != nil {
		return err
	}
	e.listener = listener
	e.serveDone = make(chan struct{})
	accepting := &readyListener{Listener: listener, ready: make(chan struct{})}
	go func() {
		e.serveErr = e.server.Serve(accepting)
		close(e.serveDone)
	}()
	select {
	case <-accepting.ready:
		return nil
	case <-e.serveDone:
		return e.serveErr
	}
}

type readyListener struct {
	net.Listener
	once  sync.Once
	ready chan struct{}
}

func (l *readyListener) Accept() (net.Conn, error) {
	l.once.Do(func() { close(l.ready) })
	return l.Listener.Accept()
}

// Addr returns the bound network address after a successful Start.
func (e *Endpoint) Addr() net.Addr {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.listener == nil {
		return nil
	}
	return e.listener.Addr()
}

// Wait returns the result of serving. Call it after Start.
func (e *Endpoint) Wait() error {
	e.mu.Lock()
	done := e.serveDone
	e.mu.Unlock()
	if done == nil {
		return errors.New("trans: gRPC endpoint has not started")
	}
	<-done
	return e.serveErr
}

func (e *Endpoint) drain() {
	e.mu.Lock()
	e.stopped = true
	e.mu.Unlock()
	e.health.Shutdown()
	e.stopWatches()
}

// Shutdown drains RPCs until the context expires, then initiates a force stop.
func (e *Endpoint) Shutdown(ctx context.Context) error {
	e.drain()
	select {
	case <-e.gracefulDone:
		return nil
	default:
	}
	e.graceful.Do(func() {
		go func() {
			e.server.GracefulStop()
			close(e.gracefulDone)
		}()
	})
	err := ctx.Err()
	if err == nil {
		select {
		case <-e.gracefulDone:
			return nil
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	// Application handlers can disregard cancellation. Keep the caller's deadline.
	e.force.Do(func() { go e.server.Stop() })
	return err
}

// Close terminates the gRPC transports immediately.
func (e *Endpoint) Close() error {
	e.drain()
	e.server.Stop()
	return nil
}
