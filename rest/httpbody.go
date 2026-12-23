package rest

import (
	"mime"
	"net/http"
	"strconv"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// httpBodyName is google.api.HttpBody, which carries a raw HTTP body and its
// media type instead of JSON. trans reads it by field name, so the gateway
// does not depend on the package that defines it.
const httpBodyName protoreflect.FullName = "google.api.HttpBody"

func isHTTPBody(desc protoreflect.MessageDescriptor) bool {
	return desc != nil && desc.FullName() == httpBodyName
}

// selectsHTTPBody reports whether fields, a path from desc, or desc itself
// when fields is empty, is a singular google.api.HttpBody.
func selectsHTTPBody(desc protoreflect.MessageDescriptor, fields []protoreflect.FieldDescriptor) bool {
	if len(fields) == 0 {
		return isHTTPBody(desc)
	}
	last := fields[len(fields)-1]
	return !last.IsList() && !last.IsMap() && isHTTPBody(last.Message())
}

// setHTTPBody stores a raw body in the HttpBody that fields select in msg,
// creating the messages on the way.
func setHTTPBody(msg protoreflect.Message, fields []protoreflect.FieldDescriptor, contentType string, data []byte) {
	for _, field := range fields {
		msg = msg.Mutable(field).Message()
	}
	desc := msg.Descriptor().Fields()
	msg.Set(desc.ByName("content_type"), protoreflect.ValueOfString(contentType))
	msg.Set(desc.ByName("data"), protoreflect.ValueOfBytes(data))
}

// getHTTPBody returns the media type and data of the HttpBody that fields
// select in msg. An unset message on the way gives an empty body.
func getHTTPBody(msg protoreflect.Message, fields []protoreflect.FieldDescriptor) (string, []byte) {
	for _, field := range fields {
		if !msg.Has(field) {
			return "", nil
		}
		msg = msg.Get(field).Message()
	}
	desc := msg.Descriptor().Fields()
	return msg.Get(desc.ByName("content_type")).String(), msg.Get(desc.ByName("data")).Bytes()
}

// startRaw writes the headers of a raw response. An empty media type is sent
// as application/octet-stream, and a negative size leaves the length out.
func startRaw(w http.ResponseWriter, contentType string, size int) {
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	h := w.Header()
	h.Del("Content-Length")
	if size >= 0 {
		h.Set("Content-Length", strconv.Itoa(size))
	}
	h.Set("Content-Type", contentType)
	h.Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
}

// checkMediaType rejects a request body that a cross-site page could send
// without a CORS preflight. JSON bodies must be labeled as JSON, or as
// newline-delimited JSON for client streams; a raw google.api.HttpBody may
// have any media type except the three that HTML forms can send.
func checkMediaType(r *http.Request, raw, stream bool) error {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		return newHTTPStatusError(http.StatusUnsupportedMediaType)
	}
	switch {
	case raw:
		switch media {
		case "application/x-www-form-urlencoded", "multipart/form-data", "text/plain":
			return newHTTPStatusError(http.StatusUnsupportedMediaType)
		}
		return nil
	case media == "application/json", len(media) > 5 && media[len(media)-5:] == "+json":
		return nil
	case stream && (media == "application/x-ndjson" || media == "application/jsonl"):
		return nil
	}
	return newHTTPStatusError(http.StatusUnsupportedMediaType)
}
