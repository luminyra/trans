package mw_test

import (
	"context"
	"crypto/tls"
	"fmt"

	"github.com/luminyra/errs"
	"github.com/luminyra/seal"
	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

// The domain declares its errors without trans: a stable code, and a message
// that clients may read.
var (
	errOrderNotFound = errs.Sentinel("order not found", errs.Code.Attr("ORDER_NOT_FOUND"), errs.Public.Attr("No such order."))
	errOrderClosed   = errs.Sentinel("order closed", errs.Code.Attr("ORDER_CLOSED"), errs.Public.Attr("The order is closed."))
)

// A service's RPC layer gives each error of the domain its canonical code
// once, and its handlers return them as they are. Clients get the code of the
// error as the reason of a google.rpc.ErrorInfo, and nothing of the text
// around it. An application's own error type takes part when it unwraps to
// an errs error.
func ExampleMapErrors() {
	const orders trans.Domain = "orders.example.com"
	toPublic := orders.MapCodes(map[string]trans.Code{
		"ORDER_NOT_FOUND": trans.NotFound,
		"ORDER_CLOSED":    trans.FailedPrecondition,
	})
	unary, stream := mw.ServerChain(mw.MapErrors(toPublic))
	options := rpc.Options{UnaryInterceptors: unary, StreamInterceptors: stream}

	for _, failure := range []error{errOrderNotFound, errs.Wrap(errOrderClosed, "charge order 42 on shard 7")} {
		handler := func(context.Context, any) (any, error) { return nil, failure }
		_, err := options.UnaryInterceptors[0](context.Background(), nil, &grpc.UnaryServerInfo{}, handler)
		st := status.Convert(rpc.Public(err)) // as the endpoint does
		problem, _ := rpc.HTTPProblem(err)    // as the gateway does
		fmt.Println(st.Code(), st.Message(), problem.Status, problem.Reason)
	}
	// Output:
	// NotFound No such order. 404 ORDER_NOT_FOUND
	// FailedPrecondition The order is closed. 400 ORDER_CLOSED
}

func ExampleBearer() {
	tokens, err := seal.ClientCredentials(seal.ClientConfig{
		TokenURL: "https://ward.internal/oauth2/token", ClientID: "orders", ClientSecret: "example-placeholder",
	})
	if err != nil {
		panic(err)
	}
	unary, stream := mw.ClientChain(mw.Bearer(seal.Forward(tokens)))
	conn, err := rpc.Dial("dns:///inventory.internal:9090", rpc.ClientOptions{
		TLS: &tls.Config{MinVersion: tls.VersionTLS12}, UnaryInterceptors: unary, StreamInterceptors: stream,
	})
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	// Pass the current request context to use its verified bearer token.
	fmt.Println(len(unary), len(stream))
	// Output: 1 1
}

func ExampleAuthorize() {
	verifier, err := seal.NewVerifier(seal.VerifierConfig{
		Issuer: "https://ward.internal", Audience: []string{"orders"},
		Keys: seal.JWKS("https://ward.internal/jwks", seal.JWKSConfig{}),
	})
	if err != nil {
		panic(err)
	}
	unary, stream := mw.ServerChain(
		mw.Authenticate(verifier.Authenticate),
		mw.Authorize(seal.RequireScopes),
	)
	options := rpc.Options{UnaryInterceptors: unary, StreamInterceptors: stream}
	fmt.Println(len(options.UnaryInterceptors), len(options.StreamInterceptors))
	// Output: 2 2
}

func ExamplePropagate() {
	// x-request-id is already selected. Opt in to other non-identity metadata.
	unary, stream := mw.ServerChain(mw.Propagate("x-correlation-id"))
	outgoingUnary, outgoingStream := mw.ClientChain(mw.PropagateOutgoing())
	fmt.Println(len(unary), len(stream), len(outgoingUnary), len(outgoingStream))
	// Output: 1 1 1 1
}
