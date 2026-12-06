package ws_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/gorilla/websocket"
	"github.com/luminyra/trans/ws"
)

// orderUpdates sends the current status of each order the client subscribes to.
type orderUpdates struct {
	statuses map[string]string
	ctx      context.Context
	replies  chan []byte
}

func (u *orderUpdates) Send(orderID []byte) error {
	status, ok := u.statuses[string(orderID)]
	if !ok {
		return fmt.Errorf("%w: unknown order ID", ws.ErrInvalidMessage)
	}
	select {
	case u.replies <- fmt.Appendf(nil, "order %s: %s", orderID, status):
		return nil
	case <-u.ctx.Done():
		return u.ctx.Err()
	}
}

func (u *orderUpdates) Recv() ([]byte, error) {
	select {
	case msg, ok := <-u.replies:
		if !ok {
			return nil, io.EOF
		}
		return msg, nil
	case <-u.ctx.Done():
		return nil, u.ctx.Err()
	}
}

// CloseSend runs when the browser sends an empty message: no more input, so
// Recv drains the remaining replies and then ends the session.
func (u *orderUpdates) CloseSend() error {
	close(u.replies)
	return nil
}

// Bridge a browser WebSocket to a stream from an ordinary net/http handler,
// without a gateway or Protobuf. Authenticate with HTTP middleware in front
// of the handler, as for any other route.
func ExampleServer_Serve() {
	sessions := &ws.Server{}
	statuses := map[string]string{"42": "paid", "43": "shipped"}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/orders:status", func(w http.ResponseWriter, r *http.Request) {
		sessions.Serve(w, r, func(ctx context.Context) (ws.Stream, error) {
			return &orderUpdates{ctx: ctx, replies: make(chan []byte, 1), statuses: statuses}, nil
		}, nil)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	defer sessions.Shutdown(context.Background())

	// Same-origin browser request: Origin matches the Host.
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/orders:status"
	conn, _, err := websocket.DefaultDialer.Dial(url, http.Header{"Origin": {server.URL}})
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	for _, msg := range []string{"42", "43", ""} {
		if err := conn.WriteMessage(websocket.TextMessage, []byte(msg)); err != nil {
			panic(err)
		}
	}
	for {
		_, msg, err := conn.ReadMessage()
		if err != nil {
			fmt.Println("closed:", websocket.IsCloseError(err, websocket.CloseNormalClosure))
			return
		}
		fmt.Println(string(msg))
	}
	// Output:
	// order 42: paid
	// order 43: shipped
	// closed: true
}
