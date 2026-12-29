package trans

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
)

// ErrTrailingJSON indicates non-whitespace data after a JSON value.
var ErrTrailingJSON = errors.New("data follows the JSON value")

// JSONBody decodes a single value with encoding/json semantics for endpoints
// with their own media types, validation and error responses. Use [ReadJSON]
// for the standard HTTP contract.
type JSONBody struct {
	MaxBytes              int64 // Defaults to 4 MiB when non-positive.
	DisallowUnknownFields bool
	UseNumber             bool
}

// Decode reads through EOF without closing r. It returns [io.EOF] for an
// empty body, [ErrTrailingJSON] for extra data and [*http.MaxBytesError]
// when the entire body, including whitespace, exceeds the limit.
func (cfg JSONBody) Decode(r io.Reader, dst any) error {
	// Check the complete stream before decoding. A decompressor may return
	// a checksum error together with the last bytes of a valid value.
	body, err := readJSONBytes(r, cfg.MaxBytes)
	if err != nil {
		return err
	}
	// Avoid buffering a complete value again in Decoder. Malformed input and
	// multiple values still need Decoder's first-value and trailing-data semantics.
	if !cfg.DisallowUnknownFields && !cfg.UseNumber && json.Valid(body) {
		return json.Unmarshal(bytes.Trim(body, " \r\n\t"), dst)
	}
	d := json.NewDecoder(bytes.NewReader(body))
	if cfg.DisallowUnknownFields {
		d.DisallowUnknownFields()
	}
	if cfg.UseNumber {
		d.UseNumber()
	}
	if err := d.Decode(dst); err != nil {
		return err
	}
	if len(bytes.Trim(body[d.InputOffset():], " \r\n\t")) != 0 {
		return ErrTrailingJSON
	}
	return nil
}

func readJSONBytes(r io.Reader, maxBytes int64) ([]byte, error) {
	if r == nil {
		return nil, nil
	}
	if maxBytes <= 0 {
		maxBytes = 4 << 20
	}
	return io.ReadAll(http.MaxBytesReader(nil, io.NopCloser(r), maxBytes))
}
