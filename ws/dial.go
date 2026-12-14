package ws

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// errHandshake reports a server response that does not complete the opening handshake.
var errHandshake = errors.New("websocket: bad handshake")

// Dialer opens client connections. Its zero value is ready for use.
// It connects directly; HTTP proxies are not supported.
type Dialer struct {
	// Header holds extra request headers, such as Origin or Authorization.
	// Sec-WebSocket-Protocol values in it are offered like Subprotocols.
	Header http.Header
	// Subprotocols are offered in Sec-WebSocket-Protocol, in order of preference.
	Subprotocols []string
	// HandshakeTimeout bounds connecting and the opening handshake. Default 10 seconds.
	HandshakeTimeout time.Duration
	// MaxMessageBytes limits received messages. Default 1 MiB, like Server.
	MaxMessageBytes int64
	// TLSConfig configures wss connections. A nil value uses the defaults
	// with the URL's host as the server name.
	TLSConfig *tls.Config
}

// Dial connects to a ws or wss URL and completes the opening handshake.
// When the server answers with anything other than a valid 101 response,
// Dial returns that response with up to 1 KiB of its body, the connection
// closed, and an error.
func (d *Dialer) Dial(ctx context.Context, rawURL string) (*Conn, *http.Response, error) {
	target, err := url.Parse(rawURL)
	if err != nil {
		return nil, nil, err
	}
	port := "80"
	switch target.Scheme {
	case "ws":
	case "wss":
		port = "443"
	default:
		return nil, nil, fmt.Errorf("websocket: unsupported URL scheme %q", target.Scheme)
	}
	if target.User != nil {
		return nil, nil, errors.New("websocket: credentials in the URL are not supported; set an Authorization header")
	}
	address := target.Host
	if target.Port() == "" {
		address = net.JoinHostPort(target.Hostname(), port)
	}
	req, key, offers, err := d.request(target)
	if err != nil {
		return nil, nil, err
	}

	timeout := d.HandshakeTimeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var dialer net.Dialer
	netConn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return nil, nil, err
	}
	deadline, _ := ctx.Deadline()
	stop := context.AfterFunc(ctx, func() { netConn.SetDeadline(time.Unix(1, 0)) })
	conn, resp, err := d.handshake(ctx, netConn, target, req, key, offers, deadline)
	if !stop() && err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = netConn.SetDeadline(time.Time{})
	}
	if err != nil {
		netConn.Close()
		return nil, resp, err
	}
	return conn, resp, nil
}

// request builds the opening handshake request.
func (d *Dialer) request(target *url.URL) (*http.Request, string, []string, error) {
	nonce := make([]byte, 16)
	_, _ = rand.Read(nonce)
	key := base64.StdEncoding.EncodeToString(nonce)
	header := make(http.Header, len(d.Header)+5)
	host := target.Host
	for name, values := range d.Header {
		switch name = http.CanonicalHeaderKey(name); name {
		case "Upgrade", "Connection", "Sec-Websocket-Key", "Sec-Websocket-Version", "Sec-Websocket-Extensions":
			return nil, "", nil, fmt.Errorf("websocket: Dialer.Header must not set %s", name)
		case "Host":
			if len(values) > 0 {
				host = values[0]
			}
		default:
			header[name] = append(header[name], values...)
		}
	}
	if len(d.Subprotocols) > 0 {
		header.Add("Sec-Websocket-Protocol", strings.Join(d.Subprotocols, ", "))
	}
	var offers []string
	for _, value := range header.Values("Sec-Websocket-Protocol") {
		for offer := range strings.SplitSeq(value, ",") {
			offers = append(offers, strings.TrimSpace(offer))
		}
	}
	header.Set("Upgrade", "websocket")
	header.Set("Connection", "Upgrade")
	header.Set("Sec-Websocket-Key", key)
	header.Set("Sec-Websocket-Version", "13")
	req := &http.Request{
		Method: http.MethodGet, URL: target, Host: host, Header: header,
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
	}
	return req, key, offers, nil
}

func (d *Dialer) handshake(ctx context.Context, netConn net.Conn, target *url.URL, req *http.Request, key string, offers []string, deadline time.Time) (*Conn, *http.Response, error) {
	if err := netConn.SetDeadline(deadline); err != nil {
		return nil, nil, err
	}
	stream := netConn
	if target.Scheme == "wss" {
		config := &tls.Config{}
		if d.TLSConfig != nil {
			config = d.TLSConfig.Clone()
		}
		if config.ServerName == "" {
			config.ServerName = target.Hostname()
		}
		client := tls.Client(netConn, config)
		if err := client.HandshakeContext(ctx); err != nil {
			return nil, nil, err
		}
		stream = client
	}
	if err := req.Write(stream); err != nil {
		return nil, nil, err
	}
	r := bufio.NewReader(stream)
	resp, err := http.ReadResponse(r, req)
	if err != nil {
		return nil, nil, err
	}
	chosen := resp.Header.Get("Sec-Websocket-Protocol")
	var problem string
	switch {
	case resp.StatusCode != http.StatusSwitchingProtocols:
		problem = "status " + resp.Status
	case !hasToken(resp.Header, "Upgrade", "websocket"), !hasToken(resp.Header, "Connection", "upgrade"):
		problem = "missing upgrade headers"
	case resp.Header.Get("Sec-Websocket-Accept") != acceptKey(key):
		problem = "wrong Sec-WebSocket-Accept"
	case resp.Header.Get("Sec-Websocket-Extensions") != "":
		problem = "unrequested extension"
	case chosen != "" && !slices.Contains(offers, chosen):
		problem = "unrequested subprotocol " + chosen
	}
	if problem != "" {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<10))
		resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(body))
		return nil, resp, fmt.Errorf("%w: %s", errHandshake, problem)
	}
	limit := d.MaxMessageBytes
	if limit <= 0 {
		limit = 1 << 20
	}
	// The reader may hold frames the server sent after its response.
	buffered, _ := r.Peek(r.Buffered())
	conn := newConn(stream, bytes.Clone(buffered), true, limit, chosen)
	return conn, resp, nil
}
