package rest

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
)

// webFrame returns one gRPC-Web frame.
func webFrame(flags byte, data []byte) []byte {
	return binary.BigEndian.AppendUint32([]byte{flags}, uint32(len(data)))[:5:5]
}

func frame(flags byte, data []byte) []byte { return append(webFrame(flags, data), data...) }

// itemBytes encodes a dyn.v1.Item with id and count.
func itemBytes(id string, count int64) []byte {
	b := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), id)
	if count != 0 {
		b = protowire.AppendVarint(protowire.AppendTag(b, 2, protowire.VarintType), uint64(count))
	}
	return b
}

// webCall posts body to path as contentType and splits the response into
// its messages and its trailer frame.
func webCall(t *testing.T, h http.Handler, path, contentType string, body []byte, header http.Header) (*httptest.ResponseRecorder, [][]byte, string) {
	t.Helper()
	r := httptest.NewRequest("POST", path, bytes.NewReader(body))
	r.Header.Set("Content-Type", contentType)
	maps.Copy(r.Header, header)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	raw := w.Body.Bytes()
	if !strings.HasPrefix(w.Header().Get("Content-Type"), grpcWebType) {
		return w, nil, ""
	}
	if strings.HasPrefix(contentType, grpcWebTextType) {
		var err error
		if raw, err = decodeWebText(raw); err != nil {
			t.Fatalf("response is not base64: %q", w.Body)
		}
	}
	var messages [][]byte
	var trailer string
	for len(raw) >= 5 {
		n := binary.BigEndian.Uint32(raw[1:5])
		data := raw[5 : 5+n]
		if raw[0]&0x80 != 0 {
			trailer = string(data)
		} else {
			messages = append(messages, data)
		}
		raw = raw[5+n:]
	}
	return w, messages, trailer
}

// itemCount reads the count of an encoded dyn.v1.Item.
func itemCount(t *testing.T, item protoreflect.MessageDescriptor, data []byte) int64 {
	t.Helper()
	msg := dynamicpb.NewMessage(item)
	if err := proto.Unmarshal(data, msg); err != nil {
		t.Fatal(err)
	}
	return msg.Get(item.Fields().ByName("count")).Int()
}

func TestGRPCWeb(t *testing.T) {
	item := itemsProto(t, nil).Messages().ByName("Item")
	g, _ := itemsGateway(t, Options{GRPCWeb: true, ResponseHeaders: []string{"etag", "x-served"}, MaxRequestBytes: 64})
	auth := http.Header{"Authorization": {"Bearer t"}}

	w, msgs, trailer := webCall(t, g, "/dyn.v1.Items/Get", "application/grpc-web+proto", frame(0, itemBytes("a", 1)), auth)
	if w.Code != 200 || w.Header().Get("Content-Type") != "application/grpc-web+proto" || w.Header().Get("Etag") != "v1" ||
		len(msgs) != 1 || itemCount(t, item, msgs[0]) != 2 || trailer != "grpc-status: 0\r\nx-served: 1\r\n" {
		t.Fatalf("unary: %d %v %q %q", w.Code, w.Header(), msgs, trailer)
	}
	if msg := dynamicpb.NewMessage(item); proto.Unmarshal(msgs[0], msg) != nil || msg.Get(item.Fields().ByName("tags")).List().Get(0).String() != "Bearer t" {
		t.Error("Authorization was not forwarded")
	}

	rec := &timedRecorder{ResponseRecorder: httptest.NewRecorder()}
	req := httptest.NewRequest("POST", "/dyn.v1.Items/Plain", bytes.NewReader(frame(0, itemBytes("ab", 0))))
	req.Header.Set("Content-Type", grpcWebType)
	g.ServeHTTP(rec, req)
	if !rec.read || !rec.write {
		t.Errorf("web deadlines %+v", rec)
	}
	// Text mode: a body of two padded base64 chunks, and a base64 response.
	f := frame(0, itemBytes("ab", 0))
	text := base64.StdEncoding.EncodeToString(f[:4]) + base64.StdEncoding.EncodeToString(f[4:])
	w, msgs, trailer = webCall(t, g, "/dyn.v1.Items/Plain", "application/grpc-web-text", []byte(text), nil)
	if w.Code != 200 || len(msgs) != 1 || itemCount(t, item, msgs[0]) != 1 || !strings.HasPrefix(trailer, "grpc-status: 0\r\n") {
		t.Fatalf("text: %d %q %q", w.Code, msgs, trailer)
	}

	// Server streaming, ending with an error after two messages.
	_, msgs, trailer = webCall(t, g, "/dyn.v1.Items/Watch", grpcWebType, frame(0, itemBytes("fail", 2)), nil)
	if len(msgs) != 2 || !strings.HasPrefix(trailer, "grpc-status: 10\r\n") {
		t.Fatalf("stream: %q %q", msgs, trailer)
	}

	for _, tc := range []struct {
		name, path, contentType string
		body                    []byte
		header                  http.Header
		code                    codes.Code
	}{
		{"backend error", "/dyn.v1.Items/Get", grpcWebType, frame(0, itemBytes("missing", 0)), nil, codes.NotFound},
		{"unknown service", "/dyn.v1.Nothing/Get", grpcWebType, nil, nil, codes.Unimplemented},
		{"unknown method", "/dyn.v1.Items/Nothing", grpcWebType, nil, nil, codes.Unimplemented},
		{"no method", "/dyn.v1.Items", grpcWebType, nil, nil, codes.Unimplemented},
		{"nested path", "/dyn.v1.Items/Get/x", grpcWebType, nil, nil, codes.Unimplemented},
		{"invalid method", "/dyn.v1.Items/G%20et", grpcWebType, nil, nil, codes.Unimplemented},
		{"compressed", "/dyn.v1.Items/Get", grpcWebType, frame(1, nil), nil, codes.Unimplemented},
		{"truncated header", "/dyn.v1.Items/Get", grpcWebType, []byte{0, 0}, nil, codes.InvalidArgument},
		{"truncated message", "/dyn.v1.Items/Get", grpcWebType, webFrame(0, make([]byte, 9)), nil, codes.InvalidArgument},
		{"trailer frame", "/dyn.v1.Items/Get", grpcWebType, frame(0x80, nil), nil, codes.InvalidArgument},
		{"bad base64", "/dyn.v1.Items/Get", grpcWebTextType, []byte("!!!!"), nil, codes.InvalidArgument},
		{"too large", "/dyn.v1.Items/Get", grpcWebType, frame(0, make([]byte, 100)), nil, codes.ResourceExhausted},
		{"bad timeout", "/dyn.v1.Items/Get", grpcWebType, nil, http.Header{"Grpc-Timeout": {"x"}}, codes.InvalidArgument},
		{"bad header", "/dyn.v1.Items/Get", grpcWebType, nil, http.Header{"Authorization": {"a\x01"}}, codes.InvalidArgument},
		{"expired", "/dyn.v1.Items/Watch", grpcWebType, frame(0, itemBytes("a", 1)), http.Header{"Grpc-Timeout": {"0n"}}, codes.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, msgs, trailer := webCall(t, g, tc.path, tc.contentType, tc.body, tc.header)
			want := "grpc-status: " + strconv.Itoa(int(tc.code)) + "\r\n"
			if w.Code != 200 || len(msgs) != 0 || !strings.HasPrefix(trailer, want) {
				t.Fatalf("%d %q %q, want %q", w.Code, msgs, trailer, want)
			}
		})
	}

	// A public status keeps its message and details.
	_, _, trailer = webCall(t, g, "/dyn.v1.Items/Get", grpcWebType, frame(0, itemBytes("detailed", 0)), nil)
	if !strings.HasPrefix(trailer, "grpc-status: 3\r\ngrpc-message: bad 100%25 item\r\ngrpc-status-details-bin: ") {
		t.Errorf("details: %q", trailer)
	}

	// A codec other than Protobuf is not gRPC-Web the gateway can forward.
	if w, _, _ := webCall(t, g, "/dyn.v1.Items/Get", "application/grpc-web+json", nil, nil); w.Code != http.StatusUnsupportedMediaType {
		t.Errorf("JSON codec: %d", w.Code)
	}
	// Without the option, gRPC-Web requests are routed like any other.
	plain, _ := itemsGateway(t, Options{})
	if w, _, _ := webCall(t, plain, "/dyn.v1.Items/Get", grpcWebType, nil, nil); w.Code != http.StatusNotFound {
		t.Errorf("disabled gRPC-Web: %d", w.Code)
	}
}

// A service registered on a gateway with Options.Conn is forwarded by its
// path, without a descriptor; an in-process service is not reachable.
func TestGRPCWebRegistered(t *testing.T) {
	conn := itemsBackend(t, itemsProto(t, nil))
	g := New(nil, Options{Conn: conn, GRPCWeb: true})
	if err := g.Register(Service{Name: "dyn.v1.Items"}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(g)
	defer server.Close()
	resp, err := http.Post(server.URL+"/dyn.v1.Items/Get", "application/grpc-web-text+proto",
		strings.NewReader(base64.StdEncoding.EncodeToString(frame(0, itemBytes("a", 0)))))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body bytes.Buffer
	_, _ = body.ReadFrom(resp.Body)
	raw, err := decodeWebText(body.Bytes())
	if err != nil || !bytes.Contains(raw, []byte("grpc-status: 0\r\n")) {
		t.Fatalf("registered service: %q %v", body.String(), err)
	}
	// Unknown methods reach the backend, which answers Unimplemented.
	if _, _, trailer := webCall(t, g, "/dyn.v1.Items/Nothing", grpcWebType, nil, nil); !strings.HasPrefix(trailer, "grpc-status: 12\r\n") {
		t.Errorf("unknown method: %q", trailer)
	}

	local := New(grpc.NewServer(), Options{GRPCWeb: true})
	registerEcho(t, local)
	if _, _, trailer := webCall(t, local, "/test.Echo/Check", grpcWebType, frame(0, nil), nil); !strings.HasPrefix(trailer, "grpc-status: 12\r\n") {
		t.Errorf("in-process service: %q", trailer)
	}
}

func TestEncodeGRPCMessage(t *testing.T) {
	for in, want := range map[string]string{
		"plain text":  "plain text",
		"100% sure":   "100%25 sure",
		"line\nbreak": "line%0Abreak",
		"café":        "caf%C3%A9",
	} {
		if got := encodeGRPCMessage(in); got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}
}

func TestDecodeWebText(t *testing.T) {
	for in, want := range map[string]string{
		"YQ==Yg==": "ab",
		"YWJj":     "abc",
		"YQ==\r\n": "a",
		"YWI=YWJj": "ababc",
		"":         "",
	} {
		if got, err := decodeWebText([]byte(in)); err != nil || string(got) != want {
			t.Errorf("%q: %q %v, want %q", in, got, err, want)
		}
	}
}
