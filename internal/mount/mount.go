// Package mount shares the one-time mount state between an endpoint and its gateway.
//
// Deprecated: rpc and rest now use rpc.Endpoint.ClaimMount. The package is
// kept only for the published rpc (up to v0.2.x) and rest (up to v0.1.x)
// releases that import it; delete it once those are no longer supported.
package mount

import "sync/atomic"

// State is embedded privately in an endpoint. Its zero value is unclaimed.
type State struct{ claimed atomic.Bool }

func (s *State) claimMount() bool { return s.claimed.CompareAndSwap(false, true) }

// Claim succeeds only on the first call for the endpoint.
func Claim(endpoint interface{ claimMount() bool }) bool { return endpoint.claimMount() }
