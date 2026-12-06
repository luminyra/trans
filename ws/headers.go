package ws

import (
	"net/http"
	"strings"
)

// Gorilla writes the 101 response directly to the hijacked connection. Preserve
// middleware response fields, while keeping framing and WS negotiation with
// the upgrader and excluding any fields nominated by Connection. A
// Sec-WebSocket-Protocol the caller chose is kept when the client offered it.
func handshakeHeaders(source http.Header, r *http.Request) http.Header {
	headers := make(http.Header)
	for name, values := range source {
		if !validHeaderName(name) {
			continue
		}
		for _, value := range values {
			if validHeaderValue(value) {
				headers.Add(name, value)
			}
		}
	}
	for _, value := range headers.Values("Connection") {
		for name := range strings.SplitSeq(value, ",") {
			headers.Del(strings.TrimSpace(name))
		}
	}
	for name := range headers {
		switch name {
		case "Connection", "Upgrade", "Content-Length", "Transfer-Encoding", "Trailer", "Te",
			"Keep-Alive", "Proxy-Connection", "Proxy-Authenticate", "Proxy-Authorization":
			delete(headers, name)
		default:
			if strings.HasPrefix(name, "Sec-Websocket-") {
				delete(headers, name)
			}
		}
	}
	if chosen := source.Values("Sec-Websocket-Protocol"); len(chosen) == 1 && validHeaderName(chosen[0]) {
		for _, value := range r.Header.Values("Sec-Websocket-Protocol") {
			for offer := range strings.SplitSeq(value, ",") {
				if strings.TrimSpace(offer) == chosen[0] {
					headers.Set("Sec-Websocket-Protocol", chosen[0])
					return headers
				}
			}
		}
	}
	return headers
}

func validHeaderName(name string) bool {
	for i := range len(name) {
		c := name[i]
		if c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' {
			continue
		}
		if !strings.ContainsRune("!#$%&'*+-.^_`|~", rune(c)) {
			return false
		}
	}
	return name != ""
}

func validHeaderValue(value string) bool {
	for i := range len(value) {
		if c := value[i]; c < ' ' && c != '\t' || c == 127 {
			return false
		}
	}
	return true
}
