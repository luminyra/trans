package rest

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/luminyra/trans/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// ServerStream binds a generated server-streaming RPC to a streaming HTTP
// response, for clients that read a response body as it arrives, such as
// fetch or curl. The request is bound as by [Unary].
//
// Each response is one line of newline-delimited JSON
// (application/x-ndjson), {"result": ...}, flushed as it is sent. An error
// before the first response is an ordinary HTTP error; a later one is a
// final line {"error": ...} holding the body an HTTP error would have.
// When the response, or its [ResponseBody] field, is a google.api.HttpBody,
// the data of each response is written as is instead, with the media type
// of the first, and a later error aborts the response.
//
// Options.UnaryTimeout does not apply; a Grpc-Timeout header bounds the call.
// [Gateway.Shutdown] ends the stream with UNAVAILABLE.
func ServerStream[In, Out any, Request Message[In], Response Message[Out]](
	pattern string,
	open func(context.Context, Request, ...grpc.CallOption) (grpc.ServerStreamingClient[Out], error),
	opts ...HTTPOption,
) Binding {
	return serverStreamBinding(pattern, opts, Request(new(In)).ProtoReflect().Descriptor(), Response(new(Out)).ProtoReflect().Descriptor(), nil,
		func() proto.Message { return Request(new(In)) },
		func() proto.Message { return Response(new(Out)) },
		func(ctx context.Context, req proto.Message) (grpc.ClientStream, error) {
			return open(ctx, req.(Request))
		})
}

// openServerStream starts a server-streaming RPC with req.
type openServerStream func(ctx context.Context, req proto.Message) (grpc.ClientStream, error)

// serverStreamBinding is [ServerStream] for any message type. It receives
// every response into one message from newResponse.
func serverStreamBinding(pattern string, opts []HTTPOption, request, response protoreflect.MessageDescriptor, types typeResolver,
	newRequest, newResponse func() proto.Message, open openServerStream) Binding {
	return newHTTPBinding(pattern, opts, request, response, types,
		func(rt *httpRoute, g *Gateway, w http.ResponseWriter, r *http.Request, params map[string]string) {
			if err := rt.readBodyFirst(g, w, r); err != nil {
				g.WriteError(w, r, err)
				return
			}
			ctx, cancel, err := unaryContext(r, 0)
			if err != nil {
				g.WriteError(w, r, err)
				return
			}
			defer cancel()
			ctx, stopped := g.untilShutdown(ctx)
			defer stopped()
			req := newRequest()
			stop := g.interruptBody(ctx, w, r)
			err = bindRequest(req, r, params, rt.rule)
			stop()
			if err != nil {
				g.WriteError(w, r, err)
				return
			}
			stream, err := open(g.outgoing(ctx, r), req)
			if err != nil {
				g.WriteError(w, r, rpc.Upstream(err, nil))
				return
			}
			// Wait for the first response, so that an early error keeps its HTTP status.
			msg := newResponse()
			err = stream.RecvMsg(msg)
			if len(g.respond) > 0 {
				// The first response or the end of the stream has arrived,
				// so the header is ready.
				header, _ := stream.Header()
				g.copyHeaders(w, header)
			}
			if err != nil && !errors.Is(err, io.EOF) {
				if len(g.respond) > 0 {
					g.copyHeaders(w, stream.Trailer())
				}
				g.WriteError(w, r, g.streamError(err, stream.Trailer()))
				return
			}
			out := chunkWriter{w: w, rc: http.NewResponseController(w)}
			if rt.rawResponse {
				var contentType string
				if err == nil {
					contentType, _ = getHTTPBody(msg.ProtoReflect(), rt.responseFields)
				}
				startRaw(w, contentType, -1)
			} else {
				h := w.Header()
				h.Del("Content-Length")
				h.Set("Content-Type", "application/x-ndjson")
				h.Set("Cache-Control", "no-cache")
				h.Set("X-Content-Type-Options", "nosniff")
				w.WriteHeader(http.StatusOK)
			}
			for err == nil {
				_, data, encodeErr := rt.encode(msg)
				if encodeErr != nil {
					err = status.Error(codes.Internal, "could not encode response")
					break
				}
				if rt.rawResponse {
					err = out.write(data)
				} else {
					err = out.line(`{"result":`, data)
				}
				if err != nil {
					return // The client went away.
				}
				err = stream.RecvMsg(msg)
			}
			switch {
			case errors.Is(err, io.EOF), r.Context().Err() != nil: // Complete, or the client went away.
			case rt.rawResponse:
				// A raw body has no way to report an error, so do not end it
				// as if it were complete.
				panic(http.ErrAbortHandler)
			default:
				err = g.streamError(err, stream.Trailer())
				if httpCode, _, body, ok := g.renderError(r, err); ok {
					g.logError(r, httpCode, err)
					_ = out.line(`{"error":`, body)
				}
			}
		})
}

// untilShutdown returns a context that [Gateway.Shutdown] cancels as well.
func (g *Gateway) untilShutdown(ctx context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(g.closing, cancel)
	return ctx, func() { stop(); cancel() }
}

// streamError is rpc.Upstream, except that a stream canceled by
// Gateway.Shutdown is UNAVAILABLE.
func (g *Gateway) streamError(err error, trailer metadata.MD) error {
	if g.closing.Err() != nil && status.Code(err) == codes.Canceled {
		return newHTTPStatusError(http.StatusServiceUnavailable)
	}
	return rpc.Upstream(err, trailer)
}

// streamWriteTimeout bounds each write of a streaming response, so that a
// client that stops reading cannot hold the stream forever, while
// http.Server.WriteTimeout, which would end a long stream, does not apply.
const streamWriteTimeout = 10 * time.Second

// chunkWriter writes and flushes the parts of a streaming response.
type chunkWriter struct {
	w  http.ResponseWriter
	rc *http.ResponseController
	b  []byte
}

func (s *chunkWriter) write(data []byte) error {
	if err := s.rc.SetWriteDeadline(time.Now().Add(streamWriteTimeout)); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	defer s.rc.SetWriteDeadline(time.Time{})
	if _, err := s.w.Write(data); err != nil {
		return err
	}
	if err := s.rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

// line writes prefix, data and a closing brace as one line.
func (s *chunkWriter) line(prefix string, data []byte) error {
	s.b = append(append(append(append(s.b[:0], prefix...), data...), '}'), '\n')
	return s.write(s.b)
}

// ClientStream binds a generated client-streaming RPC to an HTTP request
// whose body carries the messages, and answers with the single response as
// [Unary] does. [Body] is required and selects what each message is filled
// from; path and query values are bound into every message.
//
// The body is newline-delimited JSON (application/x-ndjson or
// application/jsonl), one message per line, or a single JSON message
// (application/json). Options.MaxRequestBytes limits each JSON message.
// When the body selects a google.api.HttpBody, the gateway streams the raw
// upload in chunks of up to 64 KiB. Each chunk carries the request's media
// type. The gateway applies no separate limit to the total upload size.
//
// When the RPC ends before the upload does, the gateway stops reading the
// body and answers with the RPC's outcome at once, if the ResponseWriter
// supports read deadlines, as net/http's does.
//
// Options.UnaryTimeout does not apply. http.Server.ReadTimeout bounds the
// whole upload, so use ReadHeaderTimeout on servers that accept long uploads
// and leave ReadTimeout unset.
func ClientStream[In, Out any, Request Message[In], Response Message[Out]](
	pattern string,
	open func(context.Context, ...grpc.CallOption) (grpc.ClientStreamingClient[In, Out], error),
	opts ...HTTPOption,
) Binding {
	return clientStreamBinding(pattern, opts, Request(new(In)).ProtoReflect().Descriptor(), Response(new(Out)).ProtoReflect().Descriptor(), nil,
		func() proto.Message { return Request(new(In)) },
		func() proto.Message { return Response(new(Out)) },
		func(ctx context.Context) (grpc.ClientStream, error) { return open(ctx) })
}

// openStream starts a client-streaming or bidirectional RPC.
type openStream func(ctx context.Context) (grpc.ClientStream, error)

// clientStreamBinding is [ClientStream] for any message type.
func clientStreamBinding(pattern string, opts []HTTPOption, request, response protoreflect.MessageDescriptor, types typeResolver,
	newRequest, newResponse func() proto.Message, open openStream) Binding {
	opts = append(opts[:len(opts):len(opts)], HTTPOption{func(o *httpOptions) { o.requireBody = true }})
	return newHTTPBinding(pattern, opts, request, response, types,
		func(rt *httpRoute, g *Gateway, w http.ResponseWriter, r *http.Request, params map[string]string) {
			if err := checkMediaType(r, rt.rule.rawBody, true); err != nil {
				g.WriteError(w, r, err)
				return
			}
			ctx, cancel, err := unaryContext(r, 0)
			if err != nil {
				g.WriteError(w, r, err)
				return
			}
			defer cancel()
			// Path and query values are bound into each message. Check them
			// once before the call starts.
			bare := *r
			bare.Body = nil
			if err := bindRequest(newRequest(), &bare, params, rt.rule); err != nil {
				g.WriteError(w, r, err)
				return
			}
			next := rt.messages(r, g.opts.maxRequestBytes())
			stream, err := open(g.outgoing(ctx, r))
			if err != nil {
				g.WriteError(w, r, rpc.Upstream(err, nil))
				return
			}
			// Receive while sending: when the server ends the call before the
			// upload does, stop reading the body at once instead of waiting
			// for the client's next message.
			resp := newResponse()
			var final error
			received := make(chan struct{}) // final and resp are ready
			settled := make(chan struct{})  // the body is left alone from here on
			rc := http.NewResponseController(w)
			var mu sync.Mutex
			uploading, interrupted := true, false
			go func() {
				defer close(settled)
				final = stream.RecvMsg(resp)
				mu.Lock()
				defer mu.Unlock()
				interrupted = uploading
				close(received)
				if interrupted {
					// A read deadline after the body has been read would break
					// the connection's keep-alive, so set it only before then.
					_ = rc.SetReadDeadline(time.Now())
				}
			}()
			defer func() {
				cancel() // Abandon the call, if it is still running.
				<-settled
			}()
			// endUpload stops the goroutine from interrupting the body and
			// reports whether it already has, because the server ended the
			// call first.
			endUpload := func() bool {
				mu.Lock()
				defer mu.Unlock()
				uploading = false
				return interrupted
			}
			// The body may have ended before this side knew it, and then the
			// deadline spoils the connection: do not reuse it. HTTP/2 sets
			// deadlines per request and needs nothing.
			retire := func(interrupted bool) {
				if interrupted && r.ProtoMajor == 1 {
					w.Header().Set("Connection", "close")
				}
			}
			finish := func(interrupted bool) {
				<-received
				retire(interrupted)
				g.finishClientStream(w, r, rt, stream, resp, final)
			}
			for {
				req := newRequest()
				more, err := next(req)
				if err == nil && more {
					err = bindRequest(req, &bare, params, rt.rule)
				}
				if err != nil {
					if endUpload() {
						finish(true) // The server ended the call; its outcome stands.
					} else {
						g.WriteError(w, r, err)
					}
					return
				}
				if !more {
					break
				}
				if err := stream.SendMsg(req); err != nil {
					if errors.Is(err, io.EOF) {
						break // The server ended the call; RecvMsg has its status.
					}
					retire(endUpload())
					g.WriteError(w, r, rpc.Upstream(err, nil))
					return
				}
			}
			ended := endUpload()
			_ = stream.CloseSend()
			finish(ended)
		})
}

// finishClientStream writes the outcome of a client-streaming call.
func (g *Gateway) finishClientStream(w http.ResponseWriter, r *http.Request, rt *httpRoute, stream grpc.ClientStream, resp proto.Message, err error) {
	if len(g.respond) > 0 {
		header, _ := stream.Header() // RecvMsg has returned, so the header is ready.
		g.copyHeaders(w, header)
		if err != nil {
			g.copyHeaders(w, stream.Trailer())
		}
	}
	if err != nil {
		g.WriteError(w, r, rpc.Upstream(err, stream.Trailer()))
		return
	}
	rt.writeResponse(g, w, r, resp)
}

// rawChunk is the most data one message of a streamed HttpBody carries.
const rawChunk = 64 << 10

// messages returns a function that fills the next message from the body and
// reports false when the body is exhausted.
func (rt *httpRoute) messages(r *http.Request, limit int64) func(msg proto.Message) (bool, error) {
	contentType := r.Header.Get("Content-Type")
	if rt.rule.rawBody {
		buf := make([]byte, rawChunk)
		sent := false
		return func(msg proto.Message) (bool, error) {
			n, err := io.ReadFull(r.Body, buf)
			switch {
			case errors.Is(err, io.EOF) && sent:
				return false, nil
			case err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF):
				return false, readError(err)
			}
			sent = true
			setHTTPBody(msg.ProtoReflect(), rt.rule.bodyFields, contentType, bytes.Clone(buf[:n]))
			return true, nil
		}
	}
	if media, _, _ := mime.ParseMediaType(contentType); media != "application/x-ndjson" && media != "application/jsonl" {
		done := false
		return func(msg proto.Message) (bool, error) { // A single JSON message.
			if done {
				return false, nil
			}
			done = true
			body := io.Reader(r.Body)
			if limit > 0 {
				body = io.LimitReader(body, limit+1)
			}
			raw, err := io.ReadAll(body)
			switch {
			case err != nil:
				return false, readError(err)
			case limit > 0 && int64(len(raw)) > limit:
				return false, newHTTPStatusError(http.StatusRequestEntityTooLarge)
			case len(bytes.TrimSpace(raw)) == 0:
				return false, nil
			}
			return true, decodeJSON(msg, raw, rt.rule.bodyFields, rt.types)
		}
	}
	br := bufio.NewReaderSize(r.Body, 64<<10)
	return func(msg proto.Message) (bool, error) {
		for {
			line, err := readLine(br, limit)
			if len(bytes.TrimSpace(line)) > 0 {
				return true, decodeJSON(msg, line, rt.rule.bodyFields, rt.types)
			}
			switch {
			case errors.Is(err, io.EOF):
				return false, nil
			case err != nil:
				return false, err
			}
		}
	}
}

// readLine reads one line of at most limit bytes, without its newline. A
// non-positive limit allows any length.
func readLine(br *bufio.Reader, limit int64) ([]byte, error) {
	var line []byte
	for {
		chunk, err := br.ReadSlice('\n')
		if limit > 0 && int64(len(line)+len(chunk)) > limit+1 {
			return nil, newHTTPStatusError(http.StatusRequestEntityTooLarge)
		}
		line = append(line, chunk...)
		switch {
		case err == nil:
			return line[:len(line)-1], nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF):
			// The last line has no newline, so its own limit applies.
			if limit > 0 && int64(len(line)) > limit {
				return nil, newHTTPStatusError(http.StatusRequestEntityTooLarge)
			}
			return line, io.EOF
		default:
			return nil, readError(err)
		}
	}
}

func readError(err error) error {
	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return err
	}
	if errors.Is(err, os.ErrDeadlineExceeded) {
		// The call ended while the client was still sending its body.
		return newHTTPStatusError(http.StatusRequestTimeout)
	}
	return errors.Join(status.Error(codes.InvalidArgument, "could not read request body"), err)
}
