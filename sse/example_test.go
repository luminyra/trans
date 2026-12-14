package sse_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"

	"github.com/luminyra/trans/sse"
)

// Serve an event stream from an ordinary net/http handler, without a gateway
// or Protobuf.
func ExampleServer_Serve() {
	events := &sse.Server{HeartbeatInterval: -1}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/orders/42/events", func(w http.ResponseWriter, r *http.Request) {
		events.Serve(w, r, func(ctx context.Context, emit sse.Emitter) error {
			for i, status := range []string{"created", "paid", "shipped"} {
				if err := emit(strconv.Itoa(i+1), fmt.Appendf(nil, `{"status":%q}`, status)); err != nil {
					return err
				}
			}
			return nil
		}, nil)
	})

	server := httptest.NewServer(mux)
	defer server.Close()
	defer events.Shutdown(context.Background())

	resp, err := http.Get(server.URL + "/v1/orders/42/events")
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
	// data: {"status":"created"}
	//
	// id: 2
	// data: {"status":"paid"}
	//
	// id: 3
	// data: {"status":"shipped"}
}

// Read the events of a streaming HTTP response, such as a model's reply.
func ExampleReader() {
	body := strings.NewReader("event: delta\ndata: {\"text\":\"Hel\"}\n\n" +
		": keep-alive\n\n" +
		"event: delta\ndata: {\"text\":\"lo\"}\n\n" +
		"data: [DONE]\n\n")
	r := sse.NewReader(body)
	for {
		e, err := r.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			panic(err)
		}
		fmt.Printf("%q %s\n", e.Type, e.Data)
	}
	// Output:
	// "delta" {"text":"Hel"}
	// "delta" {"text":"lo"}
	// "" [DONE]
}
