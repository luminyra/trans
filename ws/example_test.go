package ws_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"

	"github.com/gorilla/websocket"
	"github.com/luminyra/trans/ws"
)

// upper is a Stream that answers each message in upper case. A real upstream
// would be a gRPC bidirectional stream or a chat room.
type upper struct {
	ctx     context.Context
	replies chan []byte
}

func (u *upper) Send(msg []byte) error {
	select {
	case u.replies <- bytes.ToUpper(msg):
		return nil
	case <-u.ctx.Done():
		return u.ctx.Err()
	}
}

func (u *upper) Recv() ([]byte, error) {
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
func (u *upper) CloseSend() error {
	close(u.replies)
	return nil
}

// Bridge a browser WebSocket to a stream from an ordinary net/http handler,
// without a gateway or Protobuf. Authenticate with HTTP middleware in front
// of the handler, as for any other route.
func ExampleServer_Serve() {
	sessions := &ws.Server{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/upper", func(w http.ResponseWriter, r *http.Request) {
		sessions.Serve(w, r, func(ctx context.Context) (ws.Stream, error) {
			return &upper{ctx: ctx, replies: make(chan []byte, 1)}, nil
		}, nil)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	defer sessions.Shutdown(context.Background())

	// Same-origin browser request: Origin matches the Host.
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/v1/upper"
	conn, _, err := websocket.DefaultDialer.Dial(url, http.Header{"Origin": {server.URL}})
	if err != nil {
		panic(err)
	}
	defer conn.Close()
	for _, msg := range []string{"hello", "websocket", ""} {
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
	// HELLO
	// WEBSOCKET
	// closed: true
}
