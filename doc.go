// Package trans defines the error model shared by Luminyra transports and small helpers for plain net/http services.
//
// Use [HandlerFunc] with an http.ServeMux, [ReadJSON] and [WriteJSON] for JSON
// endpoints, and [WriteError] to respond with RFC 9457 problem details.
// [Status] supplies a canonical [Code]. errs.Code is an application-specific
// machine-readable code that this package leaves uninterpreted. Use [Reason]
// for a public business reason and errs.Public for a public message. Each of
// the three is read from the outermost error of the chain that sets it, so a
// boundary layer can override what a lower layer set, and an explicit Status
// takes precedence over a code inferred from a wrapped error.
//
// [Localize] translates error messages for the request's Accept-Language with
// a [Translator], such as a glot bundle, and [Params] supplies the values a
// translation mentions. gRPC servers and their gateway take the translator in
// rpc.Options. [Messages] lists the keys an API's errors need, for a test.
//
// [Limit], [LimitKeyed], [Bulkhead], [Timeout] and [CORS] are server
// [Middleware] that answer with the same problem details. The client
// subpackage holds the outgoing counterparts, http.RoundTripper middleware
// for calls to other services, and the Guard for user-supplied URLs.
package trans
