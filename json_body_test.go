package trans

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
)

func TestJSONBody(t *testing.T) {
	const input = `{"value":9007199254740993,"future":1}`
	var dst struct{ Value any }
	if err := (JSONBody{UseNumber: true}).Decode(strings.NewReader(input), &dst); err != nil || dst.Value != json.Number("9007199254740993") {
		t.Fatalf("numeric value: %v, %v", dst.Value, err)
	}
	if err := (JSONBody{DisallowUnknownFields: true}).Decode(strings.NewReader(input), &dst); err == nil || !strings.Contains(err.Error(), "future") {
		t.Fatalf("unknown field: %v", err)
	}
	var n int
	err := (JSONBody{}).Decode(strings.NewReader(`"oops"`), &n)
	if _, ok := errors.AsType[*json.UnmarshalTypeError](err); !ok {
		t.Fatalf("type error: %v", err)
	}
	for _, tail := range []string{"{}", " false", "!", "\u00a0"} {
		if err := (JSONBody{}).Decode(strings.NewReader(input+tail), &dst); !errors.Is(err, ErrTrailingJSON) {
			t.Errorf("trailing %q: %v", tail, err)
		}
	}
	for _, r := range []io.Reader{nil, strings.NewReader(" \n")} {
		if err := (JSONBody{}).Decode(r, &dst); !errors.Is(err, io.EOF) {
			t.Errorf("empty: %v", err)
		}
	}
}

func TestJSONBodyLimits(t *testing.T) {
	const body = "{}\r\t\n "
	var dst struct{}
	for _, max := range []int64{0, int64(len(body))} {
		cfg := JSONBody{MaxBytes: max}
		if err := cfg.Decode(strings.NewReader(body), &dst); err != nil {
			t.Fatal(err)
		}
		limit := max
		if limit == 0 {
			limit = 4 << 20
		}
		err := cfg.Decode(strings.NewReader(body+strings.Repeat(" ", int(limit)-len(body)+1)), &dst)
		if e, ok := errors.AsType[*http.MaxBytesError](err); !ok || e.Limit != limit {
			t.Errorf("limit %d: %v", limit, err)
		}
	}
	bad := errors.New("bad checksum")
	r := iotest.DataErrReader(io.MultiReader(strings.NewReader(body), iotest.ErrReader(bad)))
	if err := (JSONBody{}).Decode(r, &dst); !errors.Is(err, bad) {
		t.Fatalf("lost final read error: %v", err)
	}
}

type rejectingValue struct {
	calls int
	err   error
}

func (v *rejectingValue) UnmarshalJSON([]byte) error {
	v.calls++
	return v.err
}

func TestJSONBodyDecoderSemantics(t *testing.T) {
	var cfg JSONBody
	var dst struct{ Value int }
	if err := cfg.Decode(strings.NewReader(" \n{\"value\":1,\"value\":2}\t"), &dst); err != nil || dst.Value != 2 {
		t.Fatalf("duplicate key: %+v, %v", dst, err)
	}
	const invalidType = "  \n{\"value\":false} "
	want, _ := errors.AsType[*json.UnmarshalTypeError](json.NewDecoder(strings.NewReader(invalidType)).Decode(&dst))
	got, _ := errors.AsType[*json.UnmarshalTypeError](cfg.Decode(strings.NewReader(invalidType), &dst))
	if want == nil || got == nil || *got != *want {
		t.Fatalf("type error: got %+v, want %+v", got, want)
	}
	if err := cfg.Decode(strings.NewReader("{\"value\":"), &dst); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated: %v", err)
	}
	if err := cfg.Decode(strings.NewReader("{\"value\":3} !"), &dst); !errors.Is(err, ErrTrailingJSON) || dst.Value != 3 {
		t.Fatalf("first value and trailing data: %+v, %v", dst, err)
	}
	for _, input := range []string{"{}", "{} []"} {
		v := rejectingValue{err: errors.New("rejected")}
		if err := cfg.Decode(strings.NewReader(input), &v); !errors.Is(err, v.err) || v.calls != 1 {
			t.Errorf("%q: %d custom decodes, error %v", input, v.calls, err)
		}
	}
}
