// Package client hardens outgoing HTTP calls to other services and to
// addresses that users supply.
//
// [Timeout], [Retry] and [Breaker] wrap an http.RoundTripper, the outgoing
// counterparts of the rpc/mw client interceptors; compose them with
// [Chain]. Their errors carry an HTTPStatus() int method where one applies,
// so trans.WriteError reports them with the usual problem details.
//
// A [Guard] keeps a client that fetches user-supplied URLs, such as
// webhooks, away from loopback, private and link-local addresses, the cloud
// metadata service among them, checking each connection after DNS
// resolution and every redirect.
package client
