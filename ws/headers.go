package ws

import (
	"net/http"
	"strings"
)

// The 101 response goes directly to the hijacked connection. Preserve
// middleware response fields, while keeping framing and WS negotiation with
// upgrade and excluding any fields nominated by Connection. A
// Sec-WebSocket-Protocol the caller chose is kept when the client offered it.
// Otherwise the first of supported that the client offered is selected, as
// RFC 6455 section 4.2.2 allows; with no match the header is left out.
func handshakeHeaders(source http.Header, r *http.Request, supported []string) http.Header {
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
		if offered(r, chosen[0]) {
			headers.Set("Sec-Websocket-Protocol", chosen[0])
		}
		return headers
	}
	for _, name := range supported {
		if validHeaderName(name) && offered(r, name) {
			headers.Set("Sec-Websocket-Protocol", name)
			break
		}
	}
	return headers
}

// offered reports whether the client lists the subprotocol name in its
// Sec-WebSocket-Protocol headers. Subprotocol names are case-sensitive.
func offered(r *http.Request, name string) bool {
	for _, value := range r.Header.Values("Sec-Websocket-Protocol") {
		for offer := range strings.SplitSeq(value, ",") {
			if strings.TrimSpace(offer) == name {
				return true
			}
		}
	}
	return false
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
