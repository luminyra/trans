package ws

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
)

type binaryStream struct{ testStream }

func (binaryStream) Binary() bool { return true }

func TestBinaryStream(t *testing.T) {
	address := serve(t, new(Server), func(ctx context.Context) (Stream, error) {
		inputEnded := make(chan struct{})
		var requests [][]byte
		replied := false
		return binaryStream{testStream{
			send: func(data []byte) error {
				requests = append(requests, data)
				return nil
			},
			closeSend: func() error {
				close(inputEnded)
				return nil
			},
			recv: func() ([]byte, error) {
				select {
				case <-inputEnded:
					if replied {
						return nil, io.EOF
					}
					replied = true
					// Not UTF-8, and empty messages are data in binary mode.
					return append([]byte{0xfe, byte(len(requests))}, requests[0]...), nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		}}, nil
	})
	c := connect(t, address, nil)
	for _, msg := range [][]byte{{0xff, 0x00}, {}} {
		if err := c.WriteMessage(websocket.BinaryMessage, msg); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.WriteMessage(websocket.TextMessage, nil); err != nil { // Half-close.
		t.Fatal(err)
	}
	kind, data, err := c.ReadMessage()
	if err != nil || kind != websocket.BinaryMessage || string(data) != "\xfe\x02\xff\x00" {
		t.Fatalf("reply = %d %q, %v", kind, data, err)
	}
	readClose(t, c, websocket.CloseNormalClosure)
}

func TestBinaryStreamRejectsText(t *testing.T) {
	address := serve(t, new(Server), func(ctx context.Context) (Stream, error) {
		return binaryStream{testStream{
			send: func([]byte) error {
				t.Error("unexpected text message upstream")
				return nil
			},
			recv: waitForCancel(ctx),
		}}, nil
	})
	c := connect(t, address, nil)
	if err := c.WriteMessage(websocket.TextMessage, []byte("text")); err != nil {
		t.Fatal(err)
	}
	_, _, err := c.ReadMessage()
	if close, ok := errors.AsType[*websocket.CloseError](err); !ok || close.Code != websocket.CloseUnsupportedData || close.Text != "binary required" {
		t.Fatalf("read error %v, want 1003 binary required", err)
	}
}

func TestSubprotocolHeader(t *testing.T) {
	h := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Sec-WebSocket-Protocol", r.URL.Query().Get("choose"))
		new(Server).Serve(w, r, idle, nil)
	}))
	defer h.Close()
	address := "ws" + strings.TrimPrefix(h.URL, "http")
	for _, tc := range []struct {
		offer        []string
		choose, want string
	}{
		{[]string{"protobuf"}, "protobuf", "protobuf"},
		{[]string{"json, protobuf"}, "protobuf", "protobuf"},
		{[]string{"json", "protobuf"}, "protobuf", "protobuf"},
		{[]string{"json"}, "protobuf", ""}, // Not offered: dropped.
		{nil, "protobuf", ""},
		{[]string{"protobuf"}, "", ""},
	} {
		headers := http.Header{}
		for _, value := range tc.offer {
			headers.Add("Sec-WebSocket-Protocol", value)
		}
		c, resp, err := websocket.DefaultDialer.DialContext(t.Context(), address+"?choose="+tc.choose, headers)
		if err != nil {
			t.Fatalf("%q/%q: %v", tc.offer, tc.choose, err)
		}
		if got := resp.Header.Values("Sec-WebSocket-Protocol"); strings.Join(got, ",") != tc.want || c.Subprotocol() != tc.want {
			t.Errorf("%q/%q: header %q, subprotocol %q, want %q", tc.offer, tc.choose, got, c.Subprotocol(), tc.want)
		}
		c.Close()
	}
}
