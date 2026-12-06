package sse_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"

	"github.com/luminyra/trans/sse"
)

// Serve an event stream from an ordinary net/http handler, without a gateway
// or Protobuf.
func ExampleServer_Serve() {
	events := &sse.Server{HeartbeatInterval: -1}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/clock", func(w http.ResponseWriter, r *http.Request) {
		events.Serve(w, r, func(ctx context.Context, emit sse.Emitter) error {
			for i := range 3 {
				if err := emit(strconv.Itoa(i+1), fmt.Appendf(nil, `{"tick":%d}`, i+1)); err != nil {
					return err
				}
			}
			return nil
		}, nil)
	})

	server := httptest.NewServer(mux)
	defer server.Close()
	defer events.Shutdown(context.Background())

	resp, err := http.Get(server.URL + "/v1/clock")
	if err != nil {
		panic(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	fmt.Println(resp.Header.Get("Content-Type"))
	fmt.Print(string(body))
	// Output:
	// text/event-stream
	// id: 1
	// data: {"tick":1}
	//
	// id: 2
	// data: {"tick":2}
	//
	// id: 3
	// data: {"tick":3}
}
