package rest

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/luminyra/trans/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// gRPC-Web media types. A request without a codec suffix uses Protobuf.
const (
	grpcWebType     = "application/grpc-web"
	grpcWebTextType = "application/grpc-web-text"
)

// isGRPCWeb reports a request that the gRPC-Web handler serves: any POST
// whose media type is gRPC-Web, so that an unsupported codec is rejected
// rather than routed as JSON.
func isGRPCWeb(r *http.Request) bool {
	return r.Method == http.MethodPost && strings.HasPrefix(r.Header.Get("Content-Type"), grpcWebType)
}

// rawCodec forwards messages as their wire bytes, so that gRPC-Web needs
// neither the message types nor a decode and encode at the gateway. It
// reports itself as "proto", the content-subtype of the backend's codec.
type rawCodec struct{}

func (rawCodec) Marshal(v any) (mem.BufferSlice, error) {
	return mem.BufferSlice{mem.SliceBuffer(*v.(*[]byte))}, nil
}

// Unmarshal copies the message into the buffer v holds, reusing it.
func (rawCodec) Unmarshal(data mem.BufferSlice, v any) error {
	b := (*v.(*[]byte))[:0]
	for _, buf := range data {
		b = append(b, buf.ReadOnlyData()...)
	}
	*v.(*[]byte) = b
	return nil
}

func (rawCodec) Name() string { return "proto" }

var (
	// webStreamDesc carries any kind of RPC: the frames of the request are
	// sent, the send side is closed, and responses are read until the end.
	webStreamDesc = &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}
	rawCall       = []grpc.CallOption{grpc.ForceCodecV2(rawCodec{})}
	// rawStaticCall marks a method that the service's descriptor declares,
	// so that metric labels stay bounded.
	rawStaticCall = append(rawCall[:1:1], grpc.StaticMethod())
)

// serveGRPCWeb forwards a gRPC-Web call to the connection of its service
// and writes the responses and the status as gRPC-Web frames.
func (g *Gateway) serveGRPCWeb(w http.ResponseWriter, r *http.Request) {
	media, _, _ := strings.Cut(r.Header.Get("Content-Type"), ";") // gRPC-Web defines no parameters.
	media = strings.TrimSpace(media)
	text := media == grpcWebTextType || media == grpcWebTextType+"+proto"
	if !text && media != grpcWebType && media != grpcWebType+"+proto" {
		g.WriteError(w, r, newHTTPStatusError(http.StatusUnsupportedMediaType))
		return
	}
	out := webWriter{w: w, rc: http.NewResponseController(w), text: text}
	h := w.Header()
	h.Set("Content-Type", media)
	h.Set("X-Content-Type-Options", "nosniff")

	// The path is /package.Service/Method.
	service, method, ok := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	var target serviceConn
	if table := g.table.Load(); ok && table != nil {
		target, ok = table.services[service]
	}
	unary, known := target.methods[method]
	var unknown error
	switch {
	case !ok || !protoreflect.Name(method).IsValid():
		unknown = status.Errorf(codes.Unimplemented, "unknown service %s", service)
	case target.conn == nil:
		unknown = status.Errorf(codes.Unimplemented, "service %s runs in-process and is not served over gRPC-Web", service)
	case target.methods != nil && !known:
		unknown = status.Errorf(codes.Unimplemented, "unknown method %s for service %s", method, service)
	}
	if unknown != nil {
		g.logError(r, http.StatusNotFound, unknown) // A client's mistake, as a missing route is.
		if t := g.translator(r); t != nil {
			// The names in the message are the client's own; say what the
			// status says.
			if m, ok := t.Translate(strings.Join(r.Header["Accept-Language"], ","), "trans/UNIMPLEMENTED", nil); ok {
				unknown = status.Error(codes.Unimplemented, m)
			}
		}
		writeWebStatus(&out, unknown, nil, nil)
		return
	}
	if err := g.checkForwarded(r); err != nil {
		g.webStatus(&out, r, err, nil)
		return
	}
	timeout := g.opts.UnaryTimeout
	if !unary {
		timeout = 0 // Streams, or methods of unknown kind, are bounded by Grpc-Timeout only.
	}
	ctx, cancel, err := unaryContext(r, timeout)
	if err != nil {
		g.webStatus(&out, r, err, nil)
		return
	}
	defer cancel()
	ctx, stopped := g.untilShutdown(ctx)
	defer stopped()

	stop := g.interruptBody(ctx, w, r)
	messages, err := readWebRequest(w, r, text, g.opts.maxRequestBytes())
	stop()
	if err != nil {
		g.webStatus(&out, r, err, nil)
		return
	}
	opts := rawCall
	if known {
		opts = rawStaticCall
	}
	stream, err := target.conn.NewStream(g.outgoing(ctx, r), webStreamDesc, r.URL.Path, opts...)
	if err != nil {
		g.webStatus(&out, r, g.streamError(err, nil), nil)
		return
	}
	for _, msg := range messages {
		if err := stream.SendMsg(&msg); err != nil {
			break // io.EOF: the server ended the call; RecvMsg reports how.
		}
	}
	_ = stream.CloseSend()
	var msg []byte
	err = stream.RecvMsg(&msg)
	header, _ := stream.Header() // The first response or the status has arrived.
	g.copyHeaders(w, header)
	out.start()
	for err == nil {
		if out.frame(0, msg) != nil {
			return // The client went away.
		}
		err = stream.RecvMsg(&msg)
	}
	if errors.Is(err, io.EOF) {
		err = nil
	} else if r.Context().Err() != nil {
		return
	}
	if err != nil {
		err = g.streamError(err, stream.Trailer())
	}
	g.webStatus(&out, r, err, stream.Trailer())
}

// readWebRequest returns the messages of a gRPC-Web request body. limit
// bounds the decoded body; a non-positive limit allows any size.
func readWebRequest(w http.ResponseWriter, r *http.Request, text bool, limit int64) ([][]byte, error) {
	body := r.Body
	if limit > 0 {
		encoded := limit + 5 // One frame header.
		if text {
			encoded = (encoded + 2) / 3 * 4
		}
		body = http.MaxBytesReader(w, body, encoded)
	}
	raw, err := readAll(body, r.ContentLength)
	if err != nil {
		return nil, readError(err)
	}
	if text {
		if raw, err = decodeWebText(raw); err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid base64 in gRPC-Web text request")
		}
	}
	var messages [][]byte
	for len(raw) > 0 {
		if len(raw) < 5 {
			return nil, status.Error(codes.InvalidArgument, "truncated gRPC-Web frame")
		}
		flags, n := raw[0], binary.BigEndian.Uint32(raw[1:5])
		switch {
		case uint64(n) > uint64(len(raw)-5):
			return nil, status.Error(codes.InvalidArgument, "truncated gRPC-Web frame")
		case flags&1 != 0:
			return nil, status.Error(codes.Unimplemented, "compressed gRPC-Web messages are not supported")
		case flags != 0:
			return nil, status.Error(codes.InvalidArgument, "unexpected gRPC-Web frame in request")
		}
		messages = append(messages, raw[5:5+n])
		raw = raw[5+n:]
	}
	return messages, nil
}

// decodeWebText decodes base64 that may be the concatenation of padded
// chunks, as gRPC-Web text clients may send it.
func decodeWebText(src []byte) ([]byte, error) {
	src = bytes.TrimRight(src, "\r\n")
	dst := make([]byte, 0, base64.StdEncoding.DecodedLen(len(src)))
	for len(src) > 0 {
		// Decode up to and including the next padded group in one call.
		end := len(src)
		if i := bytes.IndexByte(src, '='); i >= 0 {
			end = min((i/4+1)*4, len(src))
		}
		n, err := base64.StdEncoding.Decode(dst[len(dst):cap(dst)], src[:end])
		if err != nil {
			return nil, err
		}
		dst, src = dst[:len(dst)+n], src[end:]
	}
	return dst, nil
}

// webWriter writes gRPC-Web frames, base64-encoding each frame in text mode.
type webWriter struct {
	chunkWriter
	text, started bool
	enc, trailer  []byte
}

// start writes the response header.
func (o *webWriter) start() {
	o.started = true
	o.w.WriteHeader(http.StatusOK)
}

// frame writes one frame with flags and data and flushes it.
func (o *webWriter) frame(flags byte, data []byte) error {
	o.b = append(o.b[:0], flags, 0, 0, 0, 0)
	binary.BigEndian.PutUint32(o.b[1:5], uint32(len(data)))
	o.b = append(o.b, data...)
	if !o.text {
		return o.write(o.b)
	}
	o.enc = base64.StdEncoding.AppendEncode(o.enc[:0], o.b)
	return o.write(o.enc)
}

// webStatus ends a gRPC-Web response with the trailer frame for err, nil
// for success, and the trailer metadata that Options.ResponseHeaders lists.
// It writes the response header first if it has not been written.
func (g *Gateway) webStatus(out *webWriter, r *http.Request, err error, trailer metadata.MD) {
	if err != nil {
		if p, _ := rpc.HTTPProblem(err); p != nil {
			g.logError(r, p.Status, err)
			// Translate the message of what the gateway would tell a browser,
			// keeping the status's details.
			if out := g.localize(r, p, err); out != p && out.Message != p.Message {
				st := status.Convert(rpc.Public(err)).Proto()
				st.Message = out.Message
				err = status.ErrorProto(st)
			}
		}
	}
	writeWebStatus(out, err, trailer, g.respond)
}

// writeWebStatus writes the trailer frame for err with the trailer
// metadata that respond lists.
func writeWebStatus(out *webWriter, err error, trailer metadata.MD, respond []forwardKey) {
	b := out.trailer[:0]
	if err == nil {
		b = append(b, "grpc-status: 0\r\n"...)
	} else {
		st := status.Convert(rpc.Public(err))
		b = append(strconv.AppendInt(append(b, "grpc-status: "...), int64(st.Code()), 10), "\r\n"...)
		if m := st.Message(); m != "" {
			b = append(append(append(b, "grpc-message: "...), encodeGRPCMessage(m)...), "\r\n"...)
		}
		if p := st.Proto(); len(p.GetDetails()) > 0 {
			if details, err := proto.Marshal(p); err == nil {
				b = append(b, "grpc-status-details-bin: "...)
				b = append(base64.RawStdEncoding.AppendEncode(b, details), "\r\n"...)
			}
		}
	}
	for _, key := range respond {
		for _, v := range trailer.Get(key.metadata) {
			if validHeaderValue(v) {
				b = append(append(append(append(b, key.metadata...), ": "...), v...), "\r\n"...)
			}
		}
	}
	out.trailer = b
	if !out.started {
		out.start()
	}
	_ = out.frame(0x80, b)
}

// encodeGRPCMessage percent-encodes a status message as gRPC does: bytes
// outside printable ASCII, and '%'.
func encodeGRPCMessage(m string) string {
	const hex = "0123456789ABCDEF"
	var b []byte
	for i := range len(m) {
		c := m[i]
		if c >= ' ' && c <= '~' && c != '%' {
			if b != nil {
				b = append(b, c)
			}
			continue
		}
		if b == nil {
			b = append(make([]byte, 0, len(m)+8), m[:i]...)
		}
		b = append(b, '%', hex[c>>4], hex[c&0xf])
	}
	if b == nil {
		return m
	}
	return string(b)
}
