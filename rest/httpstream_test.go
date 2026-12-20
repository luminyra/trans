package rest

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/luminyra/trans"
	"github.com/luminyra/trans/rpc"
	"github.com/luminyra/trans/sse"
	"google.golang.org/genproto/googleapis/api/httpbody"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// files is a hand-written service with every streaming shape and google.api.HttpBody.
type files struct{}

var filesDesc = grpc.ServiceDesc{
	ServiceName: "test.Files",
	HandlerType: (*any)(nil),
	Methods: []grpc.MethodDesc{
		{MethodName: "Get", Handler: unaryHandler("/test.Files/Get", files.get)},
		{MethodName: "Put", Handler: unaryHandler("/test.Files/Put", files.put)},
	},
	Streams: []grpc.StreamDesc{
		{StreamName: "Tail", Handler: filesTail, ServerStreams: true},
		{StreamName: "Download", Handler: filesDownload, ServerStreams: true},
		{StreamName: "Join", Handler: filesJoin, ClientStreams: true},
		{StreamName: "Upload", Handler: filesUpload, ClientStreams: true},
	},
}

func unaryHandler[In, Out proto.Message](method string, fn func(files, context.Context, In) (Out, error)) func(any, context.Context, func(any) error, grpc.UnaryServerInterceptor) (any, error) {
	return func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
		var in In
		in = in.ProtoReflect().New().Interface().(In)
		if err := dec(in); err != nil {
			return nil, err
		}
		return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: method}, func(ctx context.Context, req any) (any, error) {
			return fn(srv.(files), ctx, req.(In))
		})
	}
}

// get returns the requested name as a CSV document.
func (files) get(_ context.Context, in *wrapperspb.StringValue) (*httpbody.HttpBody, error) {
	return &httpbody.HttpBody{ContentType: "text/csv", Data: []byte("name\n" + in.Value + "\n")}, nil
}

// put describes the body it received.
func (files) put(_ context.Context, in *httpbody.HttpBody) (*wrapperspb.StringValue, error) {
	return wrapperspb.String(fmt.Sprintf("%s %q", in.ContentType, in.Data)), nil
}

// tail streams the comma-separated parts of its request.
func filesTail(_ any, stream grpc.ServerStream) error {
	in := new(wrapperspb.StringValue)
	if err := stream.RecvMsg(in); err != nil {
		return err
	}
	if in.Value == "" {
		return nil
	}
	for part := range strings.SplitSeq(in.Value, ",") {
		switch part {
		case "header":
			_ = stream.SetHeader(metadata.Pairs("location", "/tail/1", "x-private", "secret"))
			continue
		case "trailer":
			stream.SetTrailer(metadata.Pairs("retry-after", "5", "x-private", "secret"))
			return status.Error(codes.Unavailable, "busy")
		case "fail":
			return status.Error(codes.NotFound, "no such part")
		case "private":
			return errors.New("db password=hunter2")
		case "slow":
			<-stream.Context().Done()
			return status.FromContextError(stream.Context().Err()).Err()
		}
		if err := stream.SendMsg(wrapperspb.String(part)); err != nil {
			return err
		}
	}
	return nil
}

// download streams the parts of its request as CSV chunks.
func filesDownload(_ any, stream grpc.ServerStream) error {
	in := new(wrapperspb.StringValue)
	if err := stream.RecvMsg(in); err != nil {
		return err
	}
	for part := range strings.SplitSeq(in.Value, ",") {
		switch part {
		case "fail":
			return status.Error(codes.DataLoss, "disk failed")
		case "slow":
			<-stream.Context().Done()
			return status.FromContextError(stream.Context().Err()).Err()
		}
		if err := stream.SendMsg(&httpbody.HttpBody{ContentType: "text/csv", Data: []byte(part)}); err != nil {
			return err
		}
	}
	return nil
}

// join concatenates the messages it receives with "+".
func filesJoin(_ any, stream grpc.ServerStream) error {
	var parts []string
	for {
		in := new(wrapperspb.StringValue)
		err := stream.RecvMsg(in)
		if errors.Is(err, io.EOF) {
			return stream.SendMsg(wrapperspb.String(strings.Join(parts, "+")))
		}
		if err != nil {
			return err
		}
		if in.Value == "header" {
			_ = stream.SetHeader(metadata.Pairs("location", "/join/1", "x-private", "secret"))
			continue
		}
		if in.Value == "stop" {
			return status.Error(codes.FailedPrecondition, "stopped early")
		}
		if in.Value == "cached" {
			reply := wrapperspb.String("cached result")
			err := stream.SendMsg(reply)
			reply.Value = "reused after send"
			return err
		}
		parts = append(parts, in.Value)
	}
}

// upload counts the chunks and bytes of an HttpBody stream.
func filesUpload(_ any, stream grpc.ServerStream) error {
	var chunks, size int
	var types []string
	for {
		in := new(httpbody.HttpBody)
		err := stream.RecvMsg(in)
		if errors.Is(err, io.EOF) {
			return stream.SendMsg(wrapperspb.String(fmt.Sprintf("%d chunks, %d bytes, %s", chunks, size, strings.Join(types, " "))))
		}
		if err != nil {
			return err
		}
		chunks++
		size += len(in.Data)
		if len(types) == 0 || types[len(types)-1] != in.ContentType {
			types = append(types, in.ContentType)
		}
	}
}

// filesClient is what protoc-gen-go-grpc would generate for test.Files.
type filesClient struct{ conn grpc.ClientConnInterface }

func (c filesClient) Get(ctx context.Context, in *wrapperspb.StringValue, opts ...grpc.CallOption) (*httpbody.HttpBody, error) {
	out := new(httpbody.HttpBody)
	return out, c.conn.Invoke(ctx, "/test.Files/Get", in, out, opts...)
}

func (c filesClient) Put(ctx context.Context, in *httpbody.HttpBody, opts ...grpc.CallOption) (*wrapperspb.StringValue, error) {
	out := new(wrapperspb.StringValue)
	return out, c.conn.Invoke(ctx, "/test.Files/Put", in, out, opts...)
}

func serverStream[Out any](c filesClient, i int, name string) func(context.Context, *wrapperspb.StringValue, ...grpc.CallOption) (grpc.ServerStreamingClient[Out], error) {
	return func(ctx context.Context, in *wrapperspb.StringValue, opts ...grpc.CallOption) (grpc.ServerStreamingClient[Out], error) {
		stream, err := c.conn.NewStream(ctx, &filesDesc.Streams[i], "/test.Files/"+name, opts...)
		if err != nil {
			return nil, err
		}
		x := &grpc.GenericClientStream[wrapperspb.StringValue, Out]{ClientStream: stream}
		if err := x.ClientStream.SendMsg(in); err != nil {
			return nil, err
		}
		if err := x.ClientStream.CloseSend(); err != nil {
			return nil, err
		}
		return x, nil
	}
}

func clientStream[In, Out any](c filesClient, i int, name string) func(context.Context, ...grpc.CallOption) (grpc.ClientStreamingClient[In, Out], error) {
	return func(ctx context.Context, opts ...grpc.CallOption) (grpc.ClientStreamingClient[In, Out], error) {
		stream, err := c.conn.NewStream(ctx, &filesDesc.Streams[i], "/test.Files/"+name, opts...)
		if err != nil {
			return nil, err
		}
		return &grpc.GenericClientStream[In, Out]{ClientStream: stream}, nil
	}
}

// localFiles serves test.Files in-process with every HTTP binding shape.
func localFiles(t *testing.T, opts Options) *Gateway {
	t.Helper()
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	g := New(server, opts)
	c := filesClient{g.Conn()}
	err := g.Register(Service{
		Name:    "test.Files",
		Install: func(s grpc.ServiceRegistrar) { s.RegisterService(&filesDesc, files{}) },
		Bindings: []Binding{
			Unary("GET /files/{value}", c.Get),
			Unary("PUT /files", c.Put, Body("*")),
			ServerStream("GET /tail", serverStream[wrapperspb.StringValue](c, 0, "Tail")),
			ServerStream("POST /tail", serverStream[wrapperspb.StringValue](c, 0, "Tail"), Body("*"), ResponseBody("value")),
			ServerStream("GET /download", serverStream[httpbody.HttpBody](c, 1, "Download")),
			ClientStream("POST /join", clientStream[wrapperspb.StringValue, wrapperspb.StringValue](c, 2, "Join"), Body("*")),
			ClientStream("POST /upload", clientStream[httpbody.HttpBody, wrapperspb.StringValue](c, 3, "Upload"), Body("*")),
			ClientStream("POST /upload/{content_type}", clientStream[httpbody.HttpBody, wrapperspb.StringValue](c, 3, "Upload"), Body("*")),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func request(method, target, contentType, body string) *http.Request {
	r := httptest.NewRequest(method, target, strings.NewReader(body))
	if contentType != "" {
		r.Header.Set("Content-Type", contentType)
	}
	return r
}

func TestServerStreamNDJSON(t *testing.T) {
	g := localFiles(t, Options{})
	for _, tc := range []struct {
		name string
		r    *http.Request
		code int
		body string
	}{
		{"messages", request("GET", "/tail?value=a,b,c", "", ""), 200, `{"result":"a"}` + "\n" + `{"result":"b"}` + "\n" + `{"result":"c"}` + "\n"},
		{"empty stream", request("GET", "/tail", "", ""), 200, ""},
		{"body and response field", request("POST", "/tail", "application/json", `"x,y"`), 200, `{"result":"x"}` + "\n" + `{"result":"y"}` + "\n"},
		{"error before first", request("GET", "/tail?value=fail", "", ""), 404, `"detail":"no such part"`},
		{"error later", request("GET", "/tail?value=a,fail", "", ""), 200, `{"result":"a"}` + "\n" + `{"error":{"title":"Not Found","status":404,"detail":"no such part","code":"NOT_FOUND"}}` + "\n"},
		{"private error later", request("GET", "/tail?value=a,private", "", ""), 200, `"detail":"Internal Server Error"`},
		{"invalid body", request("POST", "/tail", "text/plain", `"x"`), 415, `"status":415`},
		{"invalid timeout", func() *http.Request {
			r := request("GET", "/tail", "", "")
			r.Header.Set("Grpc-Timeout", "x")
			return r
		}(), 400, "Grpc-Timeout"},
		{"bad query", request("GET", "/tail?value=a&value=b", "", ""), 400, "value is given more than once"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := serve(g, tc.r)
			if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.body) || strings.Contains(w.Body.String(), "hunter2") {
				t.Fatalf("response %d %q", w.Code, w.Body)
			}
			if tc.code == 200 && (w.Header().Get("Content-Type") != "application/x-ndjson" || w.Header().Get("X-Content-Type-Options") != "nosniff" || w.Header().Get("Cache-Control") != "no-cache") {
				t.Fatalf("headers %v", w.Header())
			}
			if tc.code == 200 && tc.body != "" && !w.Flushed {
				t.Fatal("stream was not flushed")
			}
		})
	}

	custom := localFiles(t, Options{ErrorBody: func(_ *http.Request, e *trans.Problem) any { return map[string]string{"code": e.Code.String()} }})
	if w := serve(custom, request("GET", "/tail?value=a,fail", "", "")); !strings.HasSuffix(w.Body.String(), `{"error":{"code":"NOT_FOUND"}}`+"\n") {
		t.Fatalf("custom error line: %q", w.Body)
	}
}

func TestServerStreamEnds(t *testing.T) {
	g := localFiles(t, Options{})
	server := httptest.NewServer(g)
	defer server.Close()
	get := func(target string, timeout string) (*http.Response, *bufio.Reader) {
		t.Helper()
		r, _ := http.NewRequestWithContext(t.Context(), "GET", server.URL+target, nil)
		if timeout != "" {
			r.Header.Set("Grpc-Timeout", timeout)
		}
		res, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { res.Body.Close() })
		return res, bufio.NewReader(res.Body)
	}

	// A deadline after the first message is an error, not the end of the stream.
	_, body := get("/tail?value=a,slow", "50m")
	if rest, _ := io.ReadAll(body); !strings.HasSuffix(string(rest), `"code":"DEADLINE_EXCEEDED"}}`+"\n") {
		t.Fatalf("deadline: %q", rest)
	}
	// A raw download that runs out of time is cut off, not complete.
	_, body = get("/download?value=a,slow", "50m")
	if rest, err := io.ReadAll(body); err == nil || string(rest) != "a" {
		t.Fatalf("download deadline: %q, %v", rest, err)
	}

	// Shutdown ends open streams with UNAVAILABLE.
	_, body = get("/tail?value=a,slow", "")
	if line, err := body.ReadString('\n'); err != nil || line != `{"result":"a"}`+"\n" {
		t.Fatalf("first line %q, %v", line, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := g.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if rest, _ := io.ReadAll(body); !strings.Contains(string(rest), `"status":503`) || !strings.Contains(string(rest), `"code":"UNAVAILABLE"`) {
		t.Fatalf("after shutdown: %q", rest)
	}
}

func TestServerStreamClientGone(t *testing.T) {
	g := localFiles(t, Options{})
	w := &failingWriter{ResponseRecorder: httptest.NewRecorder()}
	g.ServeHTTP(w, request("GET", "/tail?value=a,b", "", ""))
	if w.writes != 1 {
		t.Fatalf("kept writing after the client went away: %d writes", w.writes)
	}
}

// failingWriter fails every write, as when the client has gone away.
type failingWriter struct {
	*httptest.ResponseRecorder
	writes int
}

func (w *failingWriter) Write([]byte) (int, error) {
	w.writes++
	return 0, errors.New("client gone")
}

func TestHTTPBodyDownload(t *testing.T) {
	g := localFiles(t, Options{})
	w := serve(g, request("GET", "/files/ada", "", ""))
	if w.Code != 200 || w.Body.String() != "name\nada\n" || w.Header().Get("Content-Type") != "text/csv" || w.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("unary download %d %v %q", w.Code, w.Header(), w.Body)
	}
	w = serve(g, request("GET", "/download?value=a,b,c", "", ""))
	if w.Code != 200 || w.Body.String() != "abc" || w.Header().Get("Content-Type") != "text/csv" {
		t.Fatalf("stream download %d %v %q", w.Code, w.Header(), w.Body)
	}
	if w := serve(g, request("GET", "/download?value=fail", "", "")); w.Code != http.StatusInternalServerError {
		t.Fatalf("early failure %d %q", w.Code, w.Body)
	}

	// A failure after the first chunk aborts the response instead of ending it cleanly.
	server := httptest.NewServer(g)
	defer server.Close()
	res, err := http.Get(server.URL + "/download?value=a,fail")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err == nil || string(body) != "a" {
		t.Fatalf("aborted download read %q, %v", body, err)
	}
}

func TestHTTPBodyUnaryUpload(t *testing.T) {
	g := localFiles(t, Options{MaxRequestBytes: 8})
	for _, tc := range []struct {
		name, contentType, body string
		code                    int
		want                    string
	}{
		{"image", "image/png", "\x89PNG", 200, `"image/png \"\\x89PNG\""`},
		{"json", "application/json", `{"a":1}`, 200, `application/json`},
		{"form", "application/x-www-form-urlencoded", "a=1", 415, `"status":415`},
		{"multipart", "multipart/form-data; boundary=x", "--x--", 415, `"status":415`},
		{"text", "text/plain; charset=utf-8", "hello", 415, `"status":415`},
		{"no type", "", "hello", 415, `"status":415`},
		{"too large", "application/octet-stream", "0123456789", 413, `"status":413`},
	} {
		w := serve(g, request("PUT", "/files", tc.contentType, tc.body))
		if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.want) {
			t.Errorf("%s: %d %s", tc.name, w.Code, w.Body)
		}
	}
}

func TestClientStreamNDJSON(t *testing.T) {
	g := localFiles(t, Options{MaxRequestBytes: 16})
	long := `"` + strings.Repeat("x", 20) + `"`
	for _, tc := range []struct {
		name, contentType, body string
		code                    int
		want                    string
	}{
		{"lines", "application/x-ndjson", "\"a\"\n\n\"b\"\r\n  \n\"c\"", 200, `"a+b+c"`},
		{"jsonl", "application/jsonl", "\"a\"\n", 200, `"a"`},
		{"json", "application/json", `"a"`, 200, `"a"`},
		{"json over lines", "application/json; charset=utf-8", "\n  \"a\"  \n\n", 200, `"a"`},
		{"json is one message", "application/json", "\"a\"\n\"b\"", 400, "expected a single JSON request body"},
		{"json too large", "application/json", long, 413, `"status":413`},
		{"json empty", "application/json", "", 200, `""`},
		{"empty", "application/x-ndjson", "", 200, `""`},
		{"invalid line", "application/x-ndjson", "\"a\"\n{", 400, "invalid JSON request body"},
		{"two values on a line", "application/x-ndjson", `"a" "b"`, 400, "expected a single JSON request body"},
		{"line too long", "application/x-ndjson", "\"a\"\n" + long, 413, `"status":413`},
		{"server stops early", "application/x-ndjson", "\"a\"\n\"stop\"\n\"b\"", 400, "stopped early"},
		{"text", "text/plain", `"a"`, 415, `"status":415`},
		{"no type", "", `"a"`, 415, `"status":415`},
	} {
		w := serve(g, request("POST", "/join", tc.contentType, tc.body))
		if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.want) {
			t.Errorf("%s: %d %s", tc.name, w.Code, w.Body)
		}
	}
}

func TestClientStreamEarlyResponse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		g := localFiles(t, Options{})
		r := request("POST", "/join", "application/x-ndjson", "\"cached\"\n\"unused\"\n")
		r.Header.Set("Grpc-Timeout", "1S")
		w := serve(g, r)
		if w.Code != http.StatusOK || w.Body.String() != `"cached result"` {
			t.Fatalf("early response: %d %s", w.Code, w.Body)
		}
	})
}

func TestClientStreamFinalStatus(t *testing.T) {
	reject := func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := handler(srv, stream); err != nil {
			return err
		}
		return status.Error(codes.FailedPrecondition, "rejected after handler")
	}
	g := localFiles(t, Options{RPC: rpc.Options{StreamInterceptors: []grpc.StreamServerInterceptor{reject}}})
	w := serve(g, request("POST", "/join", "application/json", `"value"`))
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "rejected after handler") {
		t.Fatalf("final status: %d %s", w.Code, w.Body)
	}
}

func TestClientStreamUnlimited(t *testing.T) {
	g := localFiles(t, Options{MaxRequestBytes: -1})
	long := strings.Repeat("x", 5<<20)
	for _, contentType := range []string{"application/json", "application/x-ndjson"} {
		if w := serve(g, request("POST", "/join", contentType, `"`+long+`"`)); w.Code != 200 || len(w.Body.String()) < len(long) {
			t.Errorf("%s: %d", contentType, w.Code)
		}
	}
}

func TestClientStreamHTTPBody(t *testing.T) {
	g := localFiles(t, Options{MaxRequestBytes: 16}) // Limits lines, not raw uploads.
	big := strings.Repeat("x", 2*rawChunk+10)
	for _, tc := range []struct {
		name, target, contentType, body string
		code                            int
		want                            string
	}{
		{"chunks", "/upload", "application/octet-stream", big, 200, fmt.Sprintf(`"3 chunks, %d bytes, application/octet-stream"`, len(big))},
		{"exact chunk", "/upload", "image/png", strings.Repeat("x", rawChunk), 200, fmt.Sprintf(`"1 chunks, %d bytes, image/png"`, rawChunk)},
		{"empty", "/upload", "image/png", "", 200, `"1 chunks, 0 bytes, image/png"`},
		{"path into every message", "/upload/text%2Fcsv", "application/octet-stream", big, 200, `"3 chunks, 131082 bytes, text/csv"`},
		{"form", "/upload", "application/x-www-form-urlencoded", "a=1", 415, `"status":415`},
		{"no type", "/upload", "", "a", 415, `"status":415`},
	} {
		w := serve(g, request("POST", tc.target, tc.contentType, tc.body))
		if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.want) {
			t.Errorf("%s: %d %s", tc.name, w.Code, w.Body)
		}
	}

	// A broken body ends the call with 400.
	r := request("POST", "/upload", "application/octet-stream", "")
	r.Body = io.NopCloser(io.MultiReader(strings.NewReader("abc"), errReader{}))
	if w := serve(g, r); w.Code != 400 || !strings.Contains(w.Body.String(), "could not read request body") {
		t.Fatalf("broken body: %d %s", w.Code, w.Body)
	}
	r = request("POST", "/join", "application/x-ndjson", "")
	r.Body = io.NopCloser(io.MultiReader(strings.NewReader("\"a\"\n\"b"), errReader{}))
	if w := serve(g, r); w.Code != 400 {
		t.Fatalf("broken line body: %d %s", w.Code, w.Body)
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

func TestStreamBindingErrors(t *testing.T) {
	c := filesClient{}
	var bidiStream func(context.Context, ...grpc.CallOption) (grpc.BidiStreamingClient[wrapperspb.StringValue, wrapperspb.StringValue], error)
	for _, tc := range []struct {
		name    string
		binding Binding
		want    string
	}{
		{"client stream without body", ClientStream("POST /join", clientStream[wrapperspb.StringValue, wrapperspb.StringValue](c, 2, "Join")), "requires Body"},
		{"bad pattern", ServerStream("/tail", serverStream[wrapperspb.StringValue](c, 0, "Tail")), `pattern is not "METHOD /path"`},
		{"unknown body", ClientStream("POST /join", clientStream[wrapperspb.StringValue, wrapperspb.StringValue](c, 2, "Join"), Body("missing")), "unknown HTTP body field"},
		{"unknown response", ServerStream("GET /tail", serverStream[wrapperspb.StringValue](c, 0, "Tail"), ResponseBody("missing")), "unknown HTTP response body field"},
		{"resume outside SSE", ServerStream("GET /tail", serverStream[wrapperspb.StringValue](c, 0, "Tail"), Resume("value")), "Resume applies only to SSE"},
		{"SSE without method", SSE("/watch", serverStream[wrapperspb.StringValue](c, 0, "Tail"), nil), `pattern is not "METHOD /path"`},
		{"SSE with POST", SSE("POST /watch", serverStream[wrapperspb.StringValue](c, 0, "Tail"), nil), "pattern method must be GET"},
		{"SSE with body", SSE("GET /watch", serverStream[wrapperspb.StringValue](c, 0, "Tail"), nil, Body("*")), "only the Resume option"},
		{"SSE unknown resume", SSE("GET /watch", serverStream[wrapperspb.StringValue](c, 0, "Tail"), nil, Resume("missing")), "missing"},
		{"WebSocket without method", WebSocket("/chat", bidiStream), `pattern is not "METHOD /path"`},
	} {
		opts := Options{SSE: new(sse.Server), WebSocket: shutdownWS{}}
		err := New(grpc.NewServer(), opts).Register(Service{Name: "s", Install: func(grpc.ServiceRegistrar) {}, Bindings: []Binding{tc.binding}})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}

	// Failures to open the call.
	failOpen := func(context.Context, *wrapperspb.StringValue, ...grpc.CallOption) (grpc.ServerStreamingClient[wrapperspb.StringValue], error) {
		return nil, status.Error(codes.Unavailable, "dial failed")
	}
	failClient := func(context.Context, ...grpc.CallOption) (grpc.ClientStreamingClient[wrapperspb.StringValue, wrapperspb.StringValue], error) {
		return nil, status.Error(codes.Unavailable, "dial failed")
	}
	g := gatewayWithBindings(t, Options{}, ServerStream("GET /s", failOpen), ClientStream("POST /c", failClient, Body("*")))
	for _, r := range []*http.Request{request("GET", "/s", "", ""), request("POST", "/c", "application/x-ndjson", `"a"`)} {
		if w := serve(g, r); w.Code != 503 {
			t.Errorf("%s: %d %s", r.URL.Path, w.Code, w.Body)
		}
	}
	// Invalid path or query values are reported before the client stream opens.
	if w := serve(g, request("POST", "/c", "application/x-ndjson", `"a"`)); w.Code != 503 {
		t.Fatal(w.Code)
	}
	bad := gatewayWithBindings(t, Options{}, ClientStream("POST /c", failClient, Body("*")))
	r := request("POST", "/c", "application/x-ndjson", `"a"`)
	r.Header.Set("Grpc-Timeout", "bad")
	if w := serve(bad, r); w.Code != 400 {
		t.Fatalf("bad timeout: %d", w.Code)
	}
}

// sendFails is a client stream whose sends fail without ending the call.
type sendFails struct {
	grpc.ClientStreamingClient[wrapperspb.StringValue, wrapperspb.StringValue]
}

func (sendFails) SendMsg(any) error {
	return status.Error(codes.Internal, "send failed")
}

func (sendFails) RecvMsg(any) error { return status.Error(codes.Canceled, "abandoned") }

func TestClientStreamSendError(t *testing.T) {
	open := func(context.Context, ...grpc.CallOption) (grpc.ClientStreamingClient[wrapperspb.StringValue, wrapperspb.StringValue], error) {
		return sendFails{}, nil
	}
	g := gatewayWithBindings(t, Options{}, ClientStream("POST /c", open, Body("*")))
	if w := serve(g, request("POST", "/c", "application/x-ndjson", `"a"`)); w.Code != 500 {
		t.Fatalf("send error: %d %s", w.Code, w.Body)
	}
}

func TestReadLine(t *testing.T) {
	long := strings.Repeat("x", 100)
	br := bufio.NewReaderSize(strings.NewReader(long+"\nend"), 16) // Lines span several buffers.
	if line, err := readLine(br, 0); err != nil || string(line) != long {
		t.Fatalf("long line %q, %v", line, err)
	}
	if line, err := readLine(br, 0); !errors.Is(err, io.EOF) || string(line) != "end" {
		t.Fatalf("last line %q, %v", line, err)
	}
	br = bufio.NewReaderSize(strings.NewReader(long+"\n"), 16)
	if _, err := readLine(br, 50); status.Code(rpc.Public(err)) != codes.ResourceExhausted {
		t.Fatalf("over limit: %v", err)
	}
	br = bufio.NewReaderSize(strings.NewReader(strings.Repeat("y", 50)+"\n"), 16)
	if line, err := readLine(br, 50); err != nil || len(line) != 50 {
		t.Fatalf("at limit: %d, %v", len(line), err)
	}
	// A last line without a newline gets no extra byte.
	br = bufio.NewReaderSize(strings.NewReader(strings.Repeat("z", 51)), 16)
	if _, err := readLine(br, 50); status.Code(rpc.Public(err)) != codes.ResourceExhausted {
		t.Fatalf("last line over limit: %v", err)
	}
	br = bufio.NewReaderSize(strings.NewReader(strings.Repeat("z", 50)), 16)
	if line, err := readLine(br, 50); !errors.Is(err, io.EOF) || len(line) != 50 {
		t.Fatalf("last line at limit: %d, %v", len(line), err)
	}
	if _, err := readLine(bufio.NewReader(io.MultiReader(bytes.NewReader([]byte("ab")), errReader{})), 0); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("read error: %v", err)
	}
}

// An interceptor that rejects a stream before the handler reads the request
// must reach the client with its status, not as a failed send.
func TestStreamRejectedBeforeRequest(t *testing.T) {
	reject := func(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
		return status.Error(codes.Unauthenticated, "sign in first")
	}
	opts := Options{RPC: rpc.Options{StreamInterceptors: []grpc.StreamServerInterceptor{reject}}}
	g := localFiles(t, opts)
	for _, tc := range []struct {
		name string
		r    *http.Request
	}{
		{"server stream", request("GET", "/tail?value=a", "", "")},
		{"server stream body", request("POST", "/tail", "application/json", `"a"`)},
		{"download", request("GET", "/download?value=a", "", "")},
		{"client stream", request("POST", "/join", "application/x-ndjson", "\"a\"\n\"b\"\n")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 20 { // the handler finishing first used to race with the send
				w := serve(g, tc.r.Clone(t.Context()))
				if w.Code != http.StatusUnauthorized || !strings.Contains(w.Body.String(), "sign in first") {
					t.Fatalf("response %d %s", w.Code, w.Body)
				}
			}
		})
	}

	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	opts.SSE = &sse.Server{HeartbeatInterval: -1}
	gw := New(server, opts)
	c := filesClient{gw.Conn()}
	if err := gw.Register(Service{
		Name:     "test.Files",
		Install:  func(s grpc.ServiceRegistrar) { s.RegisterService(&filesDesc, files{}) },
		Bindings: []Binding{SSE("GET /events", serverStream[wrapperspb.StringValue](c, 0, "Tail"), nil)},
	}); err != nil {
		t.Fatal(err)
	}
	for range 20 {
		w := serve(gw, request("GET", "/events?value=a", "", ""))
		if w.Code != http.StatusUnauthorized || !strings.Contains(w.Body.String(), "sign in first") {
			t.Fatalf("SSE response %d %s", w.Code, w.Body)
		}
	}
}

// slowRequest sends body to the gateway over a real connection, so that
// the gateway can set read deadlines, and returns the response status once
// it arrives, or 0 after wait.
func slowRequest(t *testing.T, g *Gateway, method, target, contentType string, body io.Reader, wait time.Duration) (int, string) {
	t.Helper()
	server := httptest.NewServer(g)
	t.Cleanup(server.Close)
	r, err := http.NewRequestWithContext(t.Context(), method, server.URL+target, body)
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Content-Type", contentType)
	type result struct {
		code int
		body string
	}
	done := make(chan result, 1)
	go func() {
		resp, err := server.Client().Do(r)
		if err != nil {
			done <- result{}
			return
		}
		defer resp.Body.Close()
		data, _ := io.ReadAll(resp.Body)
		done <- result{resp.StatusCode, string(data)}
	}()
	select {
	case res := <-done:
		return res.code, res.body
	case <-time.After(wait):
		return 0, ""
	}
}

// A stalled upload must not outlast UnaryTimeout.
func TestUnaryStalledBody(t *testing.T) {
	g := localFiles(t, Options{UnaryTimeout: 50 * time.Millisecond})
	pr, pw := io.Pipe()
	t.Cleanup(func() { pw.Close() })
	go func() { _, _ = pw.Write([]byte("partial")) }()
	code, body := slowRequest(t, g, "PUT", "/files", "application/octet-stream", pr, 5*time.Second)
	if code != http.StatusRequestTimeout {
		t.Fatalf("stalled body: %d %s", code, body)
	}
}

// When the handler ends a client stream early, the gateway answers without
// waiting for the client to send more.
func TestClientStreamEndsWithHandler(t *testing.T) {
	g := localFiles(t, Options{})
	pr, pw := io.Pipe()
	t.Cleanup(func() { pw.Close() })
	go func() { _, _ = pw.Write([]byte("\"a\"\n\"stop\"\n")) }()
	code, body := slowRequest(t, g, "POST", "/join", "application/x-ndjson", pr, 5*time.Second)
	if code != http.StatusBadRequest || !strings.Contains(body, "stopped early") {
		t.Fatalf("early end: %d %s", code, body)
	}
}

// ResponseHeaders copies only the listed response metadata to the browser.
func TestResponseHeaders(t *testing.T) {
	listed := Options{ResponseHeaders: []string{"Location", "etag", "Retry-After", "set-cookie"}}
	g := localEchoHTTP(t, listed)
	w := serve(g, request("GET", "/echo/response%20headers", "", ""))
	h := w.Header()
	if w.Code != 200 || h.Get("Location") != "/echo/1" || !slices.Equal(h.Values("Etag"), []string{`"v1"`}) ||
		!slices.Equal(h.Values("Set-Cookie"), []string{"a=1", "b=2"}) || h.Get("X-Private") != "" {
		t.Fatalf("unary headers %d %v", w.Code, h)
	}
	w = serve(g, request("GET", "/echo/failing%20headers", "", ""))
	if h := w.Header(); w.Code != 503 || h.Get("Etag") != `"v1"` || h.Get("Retry-After") != "5" || h.Get("X-Private") != "" {
		t.Fatalf("unary error headers %d %v", w.Code, h)
	}
	if h := serve(localEchoHTTP(t, Options{}), request("GET", "/echo/response%20headers", "", "")).Header(); h.Get("Location") != "" || h.Get("Etag") != "" {
		t.Fatalf("headers copied by default: %v", h)
	}

	files := localFiles(t, listed)
	w = serve(files, request("GET", "/tail?value=header,a", "", ""))
	if w.Code != 200 || w.Header().Get("Location") != "/tail/1" || w.Header().Get("X-Private") != "" {
		t.Fatalf("server stream headers %d %v", w.Code, w.Header())
	}
	w = serve(files, request("GET", "/tail?value=trailer", "", ""))
	if w.Code != 503 || w.Header().Get("Retry-After") != "5" || w.Header().Get("X-Private") != "" {
		t.Fatalf("server stream error headers %d %v", w.Code, w.Header())
	}
	w = serve(files, request("POST", "/join", "application/x-ndjson", "\"header\"\n\"a\"\n"))
	if w.Code != 200 || w.Header().Get("Location") != "/join/1" || w.Header().Get("X-Private") != "" {
		t.Fatalf("client stream headers %d %v %s", w.Code, w.Header(), w.Body)
	}

	for _, name := range []string{"grpc-status", "x-trace-bin", "Content-Type", "content-length", "Transfer-Encoding", "Connection", "bad header", ""} {
		g := New(nil, Options{ResponseHeaders: []string{name}})
		if err := g.Register(testService("x.Y")); err == nil || !strings.Contains(err.Error(), "response header") {
			t.Errorf("%q: %v", name, err)
		}
	}
}

// Rejecting a client stream whose body has already arrived must not spoil
// the kept-alive connection for the requests that follow on it.
func TestClientStreamRejectionKeepsLaterRequests(t *testing.T) {
	server := httptest.NewServer(localFiles(t, Options{}))
	t.Cleanup(server.Close)
	for i := range 200 {
		resp, err := server.Client().Post(server.URL+"/join", "application/x-ndjson", strings.NewReader("\"stop\"\n"))
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(body), "stopped early") {
			t.Fatalf("request %d: %d %s %v", i, resp.StatusCode, body, err)
		}
	}
}
