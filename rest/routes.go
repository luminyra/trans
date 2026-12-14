package rest

import (
	"context"
	"maps"
	"net/http"
	"slices"
	"strings"

	"github.com/luminyra/trans/rest/route"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type adapterKind uint8

const (
	noAdapter adapterKind = iota
	sseAdapter
	webSocketAdapter
)

// Binding describes a compiled browser route. Use Unary, SSE or WebSocket
// to construct one. Register reports invalid templates before installing routes.
type Binding struct {
	method, path, service string
	pattern               route.Template
	err                   error
	adapter               adapterKind
	handle                func(*Gateway, http.ResponseWriter, *http.Request, map[string]string)
}

func newBinding(method, path string, adapter adapterKind, handle func(*Gateway, http.ResponseWriter, *http.Request, map[string]string)) Binding {
	pattern, err := route.Compile(path)
	return Binding{method: method, path: path, adapter: adapter, handle: handle, pattern: pattern, err: err}
}

// routeTable is an immutable snapshot of the installed routes, indexed by
// their literal path prefixes. Register publishes a new table atomically.
type routeTable struct {
	routes []Binding
	root   routeNode
	// rank orders the routes of one method that match a common path: the
	// more specific route has the higher rank. Register rejects routes it
	// cannot order.
	rank []int
	// verbs lists the custom verbs of the routes. A route without a verb
	// does not match a path that ends with one of them.
	verbs []string
	// services holds the connection of each registered service, by name,
	// for gRPC-Web requests.
	services map[string]serviceConn
}

// routeNode holds the routes whose literal prefix ends at this node. A
// request visits the nodes along its own path, so only routes that share
// its literal prefix are matched.
type routeNode struct {
	routes   []int
	children map[string]*routeNode
}

// with returns a table with the routes of t and next, and the services of
// t and added.
func (t *routeTable) with(next []Binding, added map[string]serviceConn) *routeTable {
	services := maps.Clone(t.services)
	if services == nil {
		services = make(map[string]serviceConn, len(added))
	}
	maps.Copy(services, added)
	return buildTable(append(slices.Clip(t.routes), next...), services)
}

// buildTable indexes routes and ranks the routes that overlap.
func buildTable(routes []Binding, services map[string]serviceConn) *routeTable {
	table := &routeTable{routes: routes, services: services}
	table.rank = make([]int, len(table.routes))
	for i, a := range table.routes {
		if verb := a.pattern.Verb(); verb != "" && !slices.Contains(table.verbs, verb) {
			table.verbs = append(table.verbs, verb)
		}
		for _, b := range table.routes {
			// b covers more paths than a, so a is more specific. Routes
			// that cover each other conflict and are never both installed.
			if a.method == b.method && b.pattern.Covers(a.pattern) && !a.pattern.Covers(b.pattern) {
				table.rank[i]++
			}
		}
	}
	// Registration is rare, so rebuild the index rather than share nodes.
	for i := range table.routes {
		n := &table.root
		for _, segment := range table.routes[i].pattern.Prefix() {
			child := n.children[segment]
			if child == nil {
				if n.children == nil {
					n.children = make(map[string]*routeNode)
				}
				child = new(routeNode)
				n.children[segment] = child
			}
			n = child
		}
		n.routes = append(n.routes, i)
	}
	return table
}

// ServeHTTP dispatches the request by its escaped path and HTTP method.
// When several bindings of the method match, the most specific one handles
// the request, whatever the order of registration: a literal segment wins
// over a variable, and a single-segment variable over a deep one, so
// "GET /users/me" wins over "GET /users/{id}" for /users/me. A binding
// without a custom verb does not match a path whose last segment ends with
// the verb of any binding, so "/jobs/7:cancel" reaches only bindings with
// ":cancel", and answers 404 or 405 when none of them has the method.
// A GET HTTP binding also answers HEAD unless a HEAD binding matches.
func (g *Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !g.enter() {
		w.Header().Set("Connection", "close")
		g.WriteError(w, r, newHTTPStatusError(http.StatusServiceUnavailable))
		return
	}
	defer g.leave()
	if g.crossOrigin != nil {
		if err := g.crossOrigin.Check(r); err != nil {
			g.WriteError(w, r, newHTTPStatusError(http.StatusForbidden))
			return
		}
	}
	if g.opts.GRPCWeb && isGRPCWeb(r) {
		g.serveGRPCWeb(w, r)
		return
	}
	table := g.table.Load()
	path, ok := route.SplitPath(r.URL.EscapedPath())
	var allowed []string
	var match, head *Binding // head is a GET route that answers HEAD, as http.ServeMux does
	var matchParams, headParams map[string]string
	matchRank, headRank := -1, -1
	if ok && table != nil {
		verbPath := slices.ContainsFunc(table.verbs, path.HasVerb)
		for n, depth := &table.root, 0; n != nil; depth++ {
			for _, i := range n.routes {
				binding := &table.routes[i]
				if verbPath && binding.pattern.Verb() == "" {
					continue
				}
				params, ok := binding.pattern.MatchPath(path)
				if !ok {
					continue
				}
				if r.Method == binding.method {
					if table.rank[i] > matchRank {
						match, matchParams, matchRank = binding, params, table.rank[i]
					}
					continue
				}
				allowed = append(allowed, binding.method)
				if binding.method == http.MethodGet && binding.adapter == noAdapter {
					allowed = append(allowed, http.MethodHead)
					if r.Method == http.MethodHead && table.rank[i] > headRank {
						head, headParams, headRank = binding, params, table.rank[i]
					}
				}
			}
			if depth == path.Len() {
				break
			}
			n = n.children[path.Segment(depth)]
		}
	}
	if match != nil {
		g.dispatch(w, r, match, matchParams)
		return
	}
	if head != nil {
		g.dispatch(w, r, head, headParams)
		return
	}
	if len(allowed) == 0 {
		g.WriteError(w, r, newHTTPStatusError(http.StatusNotFound))
		return
	}
	slices.Sort(allowed)
	w.Header().Set("Allow", strings.Join(slices.Compact(allowed), ", "))
	g.WriteError(w, r, newHTTPStatusError(http.StatusMethodNotAllowed))
}

func (g *Gateway) dispatch(w http.ResponseWriter, r *http.Request, b *Binding, params map[string]string) {
	// Error records name the route, not the path, which may hold IDs.
	r = r.WithContext(context.WithValue(r.Context(), routeKey{}, b.path))
	if g.opts.Route != nil {
		g.opts.Route(r, b.path)
	}
	if err := g.checkForwarded(r); err != nil {
		g.WriteError(w, r, err)
		return
	}
	b.handle(g, w, r, params)
}

// checkForwarded rejects a forwarded header whose value gRPC metadata
// cannot carry, so that a remote Conn and in-process calls agree, rather
// than the remote call failing with Internal.
func (g *Gateway) checkForwarded(r *http.Request) error {
	for _, key := range g.forward {
		for _, v := range r.Header[key.header] {
			for i := range len(v) {
				if v[i] < 0x20 || v[i] > 0x7e {
					return status.Errorf(codes.InvalidArgument, "invalid %s header", key.header)
				}
			}
		}
	}
	return nil
}

func (g *Gateway) enter() bool {
	g.requestMu.Lock()
	defer g.requestMu.Unlock()
	if g.drained != nil {
		return false
	}
	g.active++
	return true
}

func (g *Gateway) leave() {
	g.requestMu.Lock()
	defer g.requestMu.Unlock()
	g.active--
	if g.active == 0 && g.drained != nil {
		close(g.drained)
	}
}
