package fieldpath

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"testing"
)

// TestMirrorsRest keeps this package identical to the gateway's copy in the
// rest module, below the package comment. The copy is outside this module,
// so the test skips where only the module is present.
func TestMirrorsRest(t *testing.T) {
	theirs, err := os.ReadFile("../../../rest/internal/fieldpath/lookup.go")
	if errors.Is(err, fs.ErrNotExist) {
		t.Skip("the rest module is not checked out next to this module")
	}
	if err != nil {
		t.Fatal(err)
	}
	ours, err := os.ReadFile("lookup.go")
	if err != nil {
		t.Fatal(err)
	}
	body := func(src []byte) []byte {
		_, after, _ := bytes.Cut(src, []byte("\npackage fieldpath\n"))
		return after
	}
	if !bytes.Equal(body(ours), body(theirs)) || len(body(ours)) == 0 {
		t.Error("lookup.go differs from rest/internal/fieldpath/lookup.go; keep the two in step")
	}
}
