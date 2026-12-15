package rpc

import (
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json/v2"
	"errors"
	"strings"
	"time"

	"github.com/luminyra/coll"
	"github.com/luminyra/disc"
	"github.com/luminyra/resil"
	"github.com/luminyra/trans/rpc/internal/outbound"
	"google.golang.org/grpc"
	"google.golang.org/grpc/attributes"
	"google.golang.org/grpc/balancer/roundrobin"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/stats"
)

// ClientOptions configures a connection created by [Dial].
type ClientOptions struct {
	// Discoverer supplies instances for disc:///service targets.
	Discoverer disc.Discoverer
	// Balancer selects a registered gRPC policy. The default is round_robin.
	Balancer string
	// TLS configures transport security. A nil config selects plaintext.
	TLS *tls.Config
	// UnaryInterceptors run in order, with the first wrapping the others.
	UnaryInterceptors []grpc.UnaryClientInterceptor
	// StreamInterceptors run in order, with the first wrapping the others.
	StreamInterceptors []grpc.StreamClientInterceptor
	// StatsHandlers observe RPCs and connections.
	StatsHandlers []stats.Handler
	// DialOptions are appended after the options above.
	DialOptions []grpc.DialOption
	// TrustStatus returns the server's statuses as they are. By default a
	// status is public only when a Luminyra endpoint filtered it, so a
	// handler that returns another status reveals neither its message nor
	// its details, and [Public] replaces codes such as Unauthenticated with
	// Internal. The error keeps the original status for status.Code. Set
	// TrustStatus only for a server whose statuses may reach your callers.
	TrustStatus bool
}

// Dial creates a gRPC connection without waiting for a server. Use a standard
// gRPC target, or disc:/// followed by the full service name to watch a
// directory. Close the returned connection during application shutdown.
//
// Unless TrustStatus is set, the outermost interceptor marks the statuses
// that no Luminyra endpoint filtered, as mw.Upstream does; the interceptors
// in opts see them unchanged.
func Dial(target string, opts ClientOptions) (*grpc.ClientConn, error) {
	creds := insecure.NewCredentials()
	if opts.TLS != nil {
		creds = credentials.NewTLS(opts.TLS)
	}
	policy, _ := json.Marshal(cmp.Or(opts.Balancer, roundrobin.Name))
	unary, stream := opts.UnaryInterceptors, opts.StreamInterceptors
	if !opts.TrustStatus {
		unary = append([]grpc.UnaryClientInterceptor{outbound.Unary}, unary...)
		stream = append([]grpc.StreamClientInterceptor{outbound.Stream}, stream...)
	}
	options := []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{` + string(policy) + `:{}}]}`),
		grpc.WithChainUnaryInterceptor(unary...),
		grpc.WithChainStreamInterceptor(stream...),
	}
	if strings.HasPrefix(target, "disc:") {
		service, ok := strings.CutPrefix(target, "disc:///")
		if !ok || service == "" || strings.ContainsAny(service, "/?#") || opts.Discoverer == nil {
			return nil, errors.New("rpc: disc:///service requires a service name and a discoverer")
		}
		options = append(options, grpc.WithResolvers(directoryBuilder{opts.Discoverer}))
	}
	for _, handler := range opts.StatsHandlers {
		options = append(options, grpc.WithStatsHandler(handler))
	}
	return grpc.NewClient(target, append(options, opts.DialOptions...)...)
}

type directoryBuilder struct{ directory disc.Discoverer }

type instanceKey string

// InstanceMetadata reads a discovery metadata value from a resolved address.
func InstanceMetadata(addr resolver.Address, key string) (string, bool) {
	v, ok := addr.Attributes.Value(instanceKey(key)).(string)
	return v, ok
}

// Scheme identifies the connection-local discovery resolver.
func (directoryBuilder) Scheme() string { return "disc" }

// Build starts watching the requested service and publishing addresses to gRPC.
func (b directoryBuilder) Build(target resolver.Target, conn resolver.ClientConn, _ resolver.BuildOptions) (resolver.Resolver, error) {
	ctx, cancel := context.WithCancel(context.Background())
	r := &directoryResolver{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(r.done)
		attempt := 1
		for ctx.Err() == nil {
			err := b.directory.Watch(ctx, target.Endpoint(), func(instances []disc.Instance) {
				attempt = 1
				endpoints := coll.Map(instances, func(inst disc.Instance) resolver.Endpoint {
					var attrs *attributes.Attributes
					for k, v := range inst.Meta {
						attrs = attrs.WithValue(instanceKey(k), v)
					}
					return resolver.Endpoint{Addresses: []resolver.Address{{Addr: inst.Addr, Attributes: attrs}}}
				})
				// Watch supplies subsequent changes even if gRPC rejects this snapshot.
				_ = conn.UpdateState(resolver.State{Endpoints: endpoints})
			})
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				conn.ReportError(err)
			}
			timer := time.NewTimer((resil.Retry{MaxDelay: 30 * time.Second}).Backoff(attempt))
			select {
			case <-timer.C:
				attempt++
			case <-ctx.Done():
				timer.Stop()
			}
		}
	}()
	return r, nil
}

type directoryResolver struct {
	cancel context.CancelFunc
	done   chan struct{}
}

// ResolveNow leaves updates to the running discovery watch.
func (r *directoryResolver) ResolveNow(resolver.ResolveNowOptions) {}

// Close cancels the watch and waits for its goroutine to exit.
func (r *directoryResolver) Close() {
	r.cancel()
	<-r.done
}
