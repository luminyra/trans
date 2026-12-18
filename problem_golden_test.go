package trans_test

import (
	"bytes"
	"flag"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/luminyra/trans"
)

var updateGolden = flag.Bool("update", false, "rewrite the golden files in testdata")

// problemStatusGolden holds the problem that WriteError writes for an error
// with each HTTP error status, one per line. The sse and ws modules keep
// their own copies of the mapping and the problem format, to stay free of
// dependencies, and test them against this file.
const problemStatusGolden = "testdata/problem-status.golden"

func TestProblemStatusGolden(t *testing.T) {
	var got bytes.Buffer
	for status := 400; status < 600; status++ {
		w := httptest.NewRecorder()
		trans.WriteError(w, nil, httpError(status))
		if w.Code != status || w.Header().Get("Content-Type") != "application/problem+json" || w.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("status %d: response %d %v", status, w.Code, w.Header())
		}
		got.Write(w.Body.Bytes())
	}
	if *updateGolden {
		if err := os.WriteFile(problemStatusGolden, got.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(problemStatusGolden)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), want) {
		t.Errorf("problems differ from %s; run go test -run TestProblemStatusGolden -update and update the copies in sse and ws", problemStatusGolden)
	}
}
