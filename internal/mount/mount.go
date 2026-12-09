// Package mount shares the one-time mount state between an endpoint and its gateway.
package mount

import "sync/atomic"

// State is embedded privately in an endpoint. Its zero value is unclaimed.
type State struct{ claimed atomic.Bool }

func (s *State) claimMount() bool { return s.claimed.CompareAndSwap(false, true) }

// Claim succeeds only on the first call for the endpoint.
func Claim(endpoint interface{ claimMount() bool }) bool { return endpoint.claimMount() }
