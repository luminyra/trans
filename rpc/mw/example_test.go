package mw_test

import (
	"crypto/tls"
	"fmt"

	"github.com/luminyra/seal"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/rpc/mw"
)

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
