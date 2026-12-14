package rest

import (
	"errors"
	"fmt"
	"maps"
)

// Replace installs the routes of services, replacing the routes of any
// service of the same name that Replace or ReplaceAll installed before. It
// suits services the gateway only forwards to, such as those from
// [DynamicService], whose routes change when the gateway reloads its
// configuration.
//
// The services must have no Install function, and their names must not
// belong to services added with [Gateway.Register]. Replace checks every
// service before it changes anything, and publishes the new routes in one
// step: a request is routed either by the old routes or by the new ones,
// never by a mix. A request already in progress finishes with the binding
// that matched it, so close a replaced connection only after its requests
// drain.
func (g *Gateway) Replace(services ...Service) error {
	return g.update(services, func(string) bool { return false })
}

// ReplaceAll makes services the complete set of replaceable services: it
// installs them as [Gateway.Replace] does and removes the routes of every
// other service that Replace or ReplaceAll installed, in one step. A
// route may move from a removed service to a new one in the same call.
func (g *Gateway) ReplaceAll(services ...Service) error {
	return g.update(services, func(string) bool { return true })
}

// Remove removes the routes of the named services, which Replace or
// ReplaceAll installed, in one step. It ignores names that are not
// registered, and fails without changes for a service added with
// [Gateway.Register], whose native RPCs cannot be removed.
func (g *Gateway) Remove(names ...string) error {
	if g == nil {
		return errors.New("rest: nil gateway")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	drop := make(map[string]bool, len(names))
	for _, name := range names {
		replaceable, ok := g.services[name]
		if ok && !replaceable {
			return fmt.Errorf("rest: service %s was added with Register and cannot be removed", name)
		}
		drop[name] = ok
	}
	g.swap(nil, nil, func(name string) bool { return drop[name] })
	return nil
}

// update installs services and drops the other replaceable services for
// which drop reports true.
func (g *Gateway) update(services []Service, drop func(name string) bool) error {
	if g == nil {
		return errors.New("rest: nil gateway")
	}
	if g.err != nil {
		return g.err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	added := make(map[string]serviceConn, len(services))
	for _, s := range services {
		replaceable, registered := g.services[s.Name]
		if g.server != nil && !registered {
			_, registered = g.server.GetServiceInfo()[s.Name]
		}
		_, repeated := added[s.Name]
		switch {
		case s.Name == "":
			return errors.New("rest: service requires a name")
		case s.Install != nil:
			return fmt.Errorf("rest: Replace takes services without an installer; register %s with Register", s.Name)
		case registered && !replaceable:
			return fmt.Errorf("rest: service %s was added with Register and cannot be replaced", s.Name)
		case repeated:
			return fmt.Errorf("rest: service %s is listed twice", s.Name)
		}
		added[s.Name] = g.serviceConn(s)
	}
	// Keep the routes of the services that stay, then check the new ones
	// against them and against each other.
	removed := func(name string) bool {
		_, replaced := added[name]
		return replaced || g.services[name] && drop(name)
	}
	var keep []Binding
	if current := g.table.Load(); current != nil {
		for _, b := range current.routes {
			if !removed(b.service) {
				keep = append(keep, b)
			}
		}
	}
	var next []Binding
	for _, s := range services {
		var err error
		if next, err = g.addBindings(s, keep, next); err != nil {
			return err
		}
	}
	g.swap(append(keep, next...), added, removed)
	return nil
}

// swap publishes a table with routes, or with the current routes of the
// services that stay when routes is nil, and the services that stay plus
// added.
func (g *Gateway) swap(routes []Binding, added map[string]serviceConn, removed func(name string) bool) {
	current := g.table.Load()
	if current == nil {
		current = new(routeTable)
	}
	if routes == nil {
		for _, b := range current.routes {
			if !removed(b.service) {
				routes = append(routes, b)
			}
		}
	}
	services := make(map[string]serviceConn, len(current.services)+len(added))
	for name, conn := range current.services {
		if !removed(name) {
			services[name] = conn
		}
	}
	maps.Copy(services, added)
	for name, replaceable := range g.services {
		if replaceable && removed(name) {
			delete(g.services, name)
		}
	}
	for name := range added {
		g.services[name] = true
	}
	g.table.Store(buildTable(routes, services))
}
