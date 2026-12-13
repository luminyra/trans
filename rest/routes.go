package rest

import (
	"net/http"
	"slices"
	"strings"

	"github.com/luminyra/trans/rest/route"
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
}

// routeNode holds the routes whose literal prefix ends at this node. A
// request visits the nodes along its own path, so only routes that share
// its literal prefix are matched.
type routeNode struct {
	routes   []int
	children map[string]*routeNode
}

func (t *routeTable) with(next []Binding) *routeTable {
	table := &routeTable{routes: append(slices.Clip(t.routes), next...)}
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
	table := g.table.Load()
	path, ok := route.SplitPath(r.URL.EscapedPath())
	var allowed []string
	var head *Binding // a GET route that answers HEAD, as http.ServeMux does
	var headParams map[string]string
	if ok && table != nil {
		for n, depth := &table.root, 0; n != nil; depth++ {
			for _, i := range n.routes {
				binding := &table.routes[i]
				params, ok := binding.pattern.MatchPath(path)
				if !ok {
					continue
				}
				if r.Method == binding.method {
					g.route(r, binding)
					binding.handle(g, w, r, params)
					return
				}
				allowed = append(allowed, binding.method)
				if binding.method == http.MethodGet && binding.adapter == noAdapter {
					allowed = append(allowed, http.MethodHead)
					if r.Method == http.MethodHead && head == nil {
						head, headParams = binding, params
					}
				}
			}
			if depth == path.Len() {
				break
			}
			n = n.children[path.Segment(depth)]
		}
	}
	if head != nil {
		g.route(r, head)
		head.handle(g, w, r, headParams)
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

func (g *Gateway) route(r *http.Request, b *Binding) {
	if g.opts.Route != nil {
		g.opts.Route(r, b.path)
	}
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
