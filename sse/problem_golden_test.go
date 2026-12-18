package sse

import (
	"bytes"
	"errors"
	"io/fs"
	"net/http/httptest"
	"os"
	"testing"
)

// TestProblemMatchesTrans keeps this module's copy of the problem format and
// the status-to-code mapping identical to the root module's, which writes
// the golden file (see TestProblemStatusGolden there). The file is outside
// this module, so the test skips where only the module is present, such as
// in the module cache.
func TestProblemMatchesTrans(t *testing.T) {
	want, err := os.ReadFile("../testdata/problem-status.golden")
	if errors.Is(err, fs.ErrNotExist) {
		t.Skip("the trans root module is not checked out next to this module")
	}
	if err != nil {
		t.Fatal(err)
	}
	var got bytes.Buffer
	for status := 400; status < 600; status++ {
		w := httptest.NewRecorder()
		writeProblem(w, status, problemCode(status))
		if w.Code != status || w.Header().Get("Content-Type") != "application/problem+json" || w.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("status %d: response %d %v", status, w.Code, w.Header())
		}
		got.Write(w.Body.Bytes())
	}
	for i, line := range bytes.SplitAfter(got.Bytes(), []byte("\n")) {
		if wantLine := bytes.SplitAfter(want, []byte("\n")); i >= len(wantLine) || !bytes.Equal(line, wantLine[i]) {
			t.Errorf("status %d: got %s", 400+i, line)
		}
	}
}
