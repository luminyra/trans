// Package problem encodes the browser-facing RFC 9457 error representation.
package problem

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
)

// Marshal encodes an HTTP problem with an optional type and ProtoJSON details.
func Marshal(typ string, status int, code, detail string, details []jsontext.Value) []byte {
	title := http.StatusText(status)
	if status == 499 {
		title = "Client Closed Request"
	}
	data, _ := json.Marshal(struct {
		Type    string           `json:"type,omitempty"`
		Title   string           `json:"title"`
		Status  int              `json:"status"`
		Detail  string           `json:"detail"`
		Code    string           `json:"code"`
		Details []jsontext.Value `json:"details,omitempty"`
	}{typ, title, status, detail, code, details})
	return data
}
