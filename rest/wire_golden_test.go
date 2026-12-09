package rest

import (
	"bytes"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func checkWireGolden(t *testing.T, ext string, got []byte) {
	t.Helper()
	name := strings.ReplaceAll(t.Name(), "/", "_") + ext
	path := filepath.Join("testdata", "wire", name)
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("wire bytes differ in %s\ngot  %q\nwant %q", path, got, want)
	}
}

func checkHTTPGolden(t *testing.T, w *httptest.ResponseRecorder) {
	t.Helper()
	var wire bytes.Buffer
	fmt.Fprintf(&wire, "%d\r\n", w.Code)
	if err := w.Header().Write(&wire); err != nil {
		t.Fatal(err)
	}
	wire.WriteString("\r\n")
	wire.Write(w.Body.Bytes())
	checkWireGolden(t, ".http", wire.Bytes())
}

func checkStatusGolden(t *testing.T, st *status.Status) {
	t.Helper()
	wire, err := (proto.MarshalOptions{Deterministic: true}).Marshal(st.Proto())
	if err != nil {
		t.Fatal(err)
	}
	checkWireGolden(t, ".binpb", wire)
}
