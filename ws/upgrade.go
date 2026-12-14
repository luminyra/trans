package ws

import (
	"bufio"
	"bytes"
	"crypto/sha1"
	"encoding/base64"
	"net/http"
	"strings"
	"time"
)

// acceptGUID is the fixed suffix of the Sec-WebSocket-Accept hash (RFC 6455 section 1.3).
const acceptGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

func acceptKey(key string) string {
	sum := sha1.Sum([]byte(key + acceptGUID))
	return base64.StdEncoding.EncodeToString(sum[:])
}

// upgrade checks the opening handshake, hijacks the connection and writes
// the 101 response with header. A statusError means that nothing has been
// written and the caller should reject the request with that status; any
// other error means the connection was hijacked and is now closed.
func upgrade(w http.ResponseWriter, r *http.Request, header http.Header, checkOrigin func(*http.Request) bool, timeout time.Duration, limit int64) (*Conn, error) {
	switch {
	case !hasToken(r.Header, "Connection", "upgrade"), !hasToken(r.Header, "Upgrade", "websocket"):
		return nil, statusError(http.StatusBadRequest)
	case r.Method != http.MethodGet:
		return nil, statusError(http.StatusMethodNotAllowed)
	case r.Header.Get("Sec-Websocket-Version") != "13":
		return nil, statusError(http.StatusBadRequest)
	case !checkOrigin(r):
		return nil, statusError(http.StatusForbidden)
	}
	key := r.Header.Get("Sec-Websocket-Key")
	if nonce, err := base64.StdEncoding.DecodeString(key); err != nil || len(nonce) != 16 {
		return nil, statusError(http.StatusBadRequest)
	}
	netConn, rw, err := http.NewResponseController(w).Hijack()
	if err != nil {
		return nil, statusError(http.StatusInternalServerError)
	}
	var response bytes.Buffer
	response.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ")
	response.WriteString(acceptKey(key))
	response.WriteString("\r\n")
	_ = header.Write(&response)
	response.WriteString("\r\n")
	// The http.Server may have left deadlines on the hijacked connection.
	err = netConn.SetDeadline(time.Now().Add(timeout))
	if err == nil {
		_, err = netConn.Write(response.Bytes())
	}
	if err == nil {
		err = netConn.SetDeadline(time.Time{})
	}
	if err != nil {
		netConn.Close()
		return nil, err
	}
	// The reader may already hold frames the client sent after its request.
	// Read the rest from the connection itself: the hijacked reader still
	// reports read errors to net/http, which then cancels the request
	// context before the session can record why it ended.
	var buffered []byte
	if n := rw.Reader.Buffered(); n > 0 {
		b, _ := rw.Reader.Peek(n)
		buffered = bytes.Clone(b)
	}
	releaseBuffers(rw)
	return newConn(netConn, buffered, false, limit, header.Get("Sec-Websocket-Protocol")), nil
}

// releaseBuffers drops the 4 KiB buffers of the hijacked reader and writer,
// which belong to the caller of Hijack. net/http keeps pointers to them
// while the handler runs, so a handler that serves the connection would
// otherwise hold 8 KiB it never uses.
func releaseBuffers(rw *bufio.ReadWriter) {
	if rw == nil {
		return
	}
	if rw.Reader != nil {
		*rw.Reader = bufio.Reader{}
	}
	if rw.Writer != nil {
		*rw.Writer = bufio.Writer{}
	}
}

// hasToken reports whether a comma-separated header lists token, ignoring case.
func hasToken(h http.Header, name, token string) bool {
	for _, value := range h.Values(name) {
		for item := range strings.SplitSeq(value, ",") {
			if strings.EqualFold(strings.TrimSpace(item), token) {
				return true
			}
		}
	}
	return false
}
