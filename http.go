package trans

import (
	"bufio"
	"encoding"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"reflect"
	"slices"
	"strings"

	"github.com/luminyra/errs"
	"github.com/luminyra/veto"
)

// HandlerFunc is an http.Handler that may fail. ServeHTTP writes a returned
// error with WriteError. Once the response starts, it leaves the response
// alone. It logs the error with slog.Default at level Error when the
// response has started or when the error maps to a 5xx status, since the
// client then learns nothing about the cause, and at level Debug otherwise,
// such as for a 4xx status.
type HandlerFunc func(http.ResponseWriter, *http.Request) error

// ServeHTTP calls f and writes the error it returns as the response, unless f
// has already started the response; it logs the error as described above.
func (f HandlerFunc) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	response := trackResponse(w)
	err := f(response, r)
	if err == nil {
		return
	}
	if response.started {
		logHandlerError(r, err, slog.LevelError)
		return
	}
	if p := Public(err); p != nil {
		level := slog.LevelDebug
		if p.Status >= 500 {
			level = slog.LevelError
		}
		logHandlerError(r, err, level, slog.Int("status", p.Status))
	}
	WriteError(response, r, err)
}

func logHandlerError(r *http.Request, err error, level slog.Level, attrs ...slog.Attr) {
	logger := slog.Default()
	if !logger.Enabled(r.Context(), level) {
		return
	}
	attrs = append([]slog.Attr{slog.String("method", r.Method), slog.String("path", r.URL.Path), slog.Any("error", err)}, attrs...)
	logger.LogAttrs(r.Context(), level, "http handler error", attrs...)
}

type responseWriter struct {
	http.ResponseWriter
	started bool
}

func trackResponse(w http.ResponseWriter) *responseWriter {
	if response, ok := w.(*responseWriter); ok {
		return response
	}
	return &responseWriter{ResponseWriter: w}
}

func (w *responseWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *responseWriter) WriteHeader(status int) {
	w.ResponseWriter.WriteHeader(status)
	w.started = w.started || status == http.StatusSwitchingProtocols || status >= 200
}

func (w *responseWriter) Write(body []byte) (int, error) {
	w.started = true
	return w.ResponseWriter.Write(body)
}

func (w *responseWriter) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	w.started = w.started || !errors.Is(err, http.ErrNotSupported)
	return err
}

// Flush lets handlers that assert http.Flusher stream through the wrapper.
// It does nothing when the underlying writer cannot flush.
func (w *responseWriter) Flush() { _ = w.FlushError() }

// ReadFrom keeps the underlying writer's io.ReaderFrom, such as sendfile
// for io.Copy and http.ServeContent.
func (w *responseWriter) ReadFrom(src io.Reader) (int64, error) {
	if from, ok := w.ResponseWriter.(io.ReaderFrom); ok {
		w.started = true
		return from.ReadFrom(src)
	}
	return io.Copy(struct{ io.Writer }{w}, src)
}

func (w *responseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	conn, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	w.started = w.started || err == nil
	return conn, rw, err
}

type requestStatus int

func (e requestStatus) Error() string   { return http.StatusText(int(e)) }
func (e requestStatus) HTTPStatus() int { return int(e) }

// ReadJSON decodes a JSON request body of at most 4 MiB into v.
// Like trans/rest request bodies, it ignores unknown members, so a server
// accepts clients that send newer fields. It rejects unsupported content
// types, malformed JSON and trailing data. A value of the wrong type, such
// as a string for a number field, becomes a validation error that names
// the field by its position in the body, as in "items[2].qty must be a
// number", so the client receives 400 with a BadRequest field violation.
// Every error keeps the decoder's or reader's error in its chain for logs.
// After decoding, it calls Validate() error on v when available. It returns
// a veto validation error, an error with a valid [Status] and one with a
// Problem method unchanged; any other error becomes InvalidArgument with the
// public message "request is invalid", keeping the error as its cause.
func ReadJSON(r *http.Request, v any) error {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || !(media == "application/json" || strings.Contains(media, "/") && strings.HasSuffix(media, "+json")) {
		return requestStatus(http.StatusUnsupportedMediaType)
	}
	body, err := readJSONBytes(r.Body, 0)
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		return err
	}
	if err != nil {
		return errs.Wrap(err, "read JSON request body", Status(InvalidArgument),
			errs.Public.Attr("request body could not be read"))
	}
	if err := json.Unmarshal(body, v); err != nil {
		return decodeError(err)
	}
	if validator, ok := v.(interface{ Validate() error }); ok {
		return validationError(validator.Validate())
	}
	return nil
}

// invalidRequest is the public message of a failed Validate call that does
// not describe itself.
const invalidRequest = "request is invalid"

// validationError returns err from Validate as it is when it says how the
// client should see it: a veto validation error, a valid explicit [Status]
// or a Problem method. Any other error becomes InvalidArgument with a fixed
// public message and keeps err as its cause.
func validationError(err error) error {
	if err == nil {
		return nil
	}
	if v, ok := errors.AsType[*veto.Error](err); ok && v != nil {
		return err
	}
	if code, ok := statusKey.Outer(err); ok && code != OK && code < Code(len(codeNames)) {
		return err
	}
	if _, ok := errors.AsType[interface {
		error
		Problem() *Problem
	}](err); ok {
		return err
	}
	return errs.Wrap(err, "validate request", Status(InvalidArgument), errs.Public.Attr(invalidRequest))
}

// decodeError describes a JSON decoding failure without revealing Go types.
func decodeError(err error) error {
	semantic, ok := errors.AsType[*json.SemanticError](err)
	if _, syntax := errors.AsType[*jsontext.SyntacticError](err); !ok || syntax {
		return errs.Wrap(err, "invalid JSON request body", Status(InvalidArgument),
			errs.Public.Attr("request body is not valid JSON"))
	}
	field := fieldPath(semantic.JSONPointer)
	violation := veto.Violation{Field: field, Reason: "INVALID_VALUE", Message: "has an invalid value"}
	if want, kind := expectedKind(semantic.GoType); want != 0 && semantic.JSONKind != 0 && semantic.JSONKind != want &&
		!(want == 't' && semantic.JSONKind == 'f') {
		violation.Reason, violation.Message = "INVALID_TYPE", "must be "+kind
		violation.Params = map[string]any{"type": jsonTypeName(want)}
	}
	if field == "" {
		violation.Message = bodyPrefix + violation.Message
	}
	return errs.Wrap(errors.Join(&veto.Error{Violations: []veto.Violation{violation}}, err),
		"JSON request body does not match the expected schema", Status(InvalidArgument))
}

// bodyPrefix starts the message of a violation by the body as a whole.
const bodyPrefix = "request body "

// jsonTypeName names a kind that expectedKind returns, for a translator.
func jsonTypeName(kind jsontext.Kind) string {
	switch kind {
	case '0':
		return "number"
	case '"':
		return "string"
	case 't':
		return "boolean"
	case '{':
		return "object"
	}
	return "array"
}

// fieldPath turns a JSON pointer into a field path such as "items[2].qty".
func fieldPath(pointer jsontext.Pointer) string {
	var path strings.Builder
	for token := range pointer.Tokens() {
		if path.Len() > 0 && token != "" && strings.Trim(token, "0123456789") == "" {
			path.WriteString("[" + token + "]")
			continue
		}
		if path.Len() > 0 {
			path.WriteByte('.')
		}
		path.WriteString(token)
	}
	return path.String()
}

// expectedKind returns the JSON kind that decodes into t by default, or 0
// when t decodes itself or accepts several kinds.
func expectedKind(t reflect.Type) (jsontext.Kind, string) {
	if t == nil {
		return 0, ""
	}
	pointer := reflect.PointerTo(t)
	for _, custom := range []reflect.Type{
		reflect.TypeFor[json.Unmarshaler](), reflect.TypeFor[json.UnmarshalerFrom](), reflect.TypeFor[encoding.TextUnmarshaler](),
	} {
		if t.Implements(custom) || pointer.Implements(custom) {
			return 0, ""
		}
	}
	switch t.Kind() {
	case reflect.Bool:
		return 't', "true or false"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64:
		return '0', "a number"
	case reflect.String:
		return '"', "a string"
	case reflect.Struct, reflect.Map:
		return '{', "an object"
	case reflect.Slice, reflect.Array:
		if t.Elem().Kind() == reflect.Uint8 {
			return '"', "a string" // base64
		}
		return '[', "an array"
	}
	return 0, ""
}

// WriteJSON encodes v as a JSON response with the given status. An encoding
// error is returned before any headers or body are written.
func WriteJSON(w http.ResponseWriter, status int, v any) error {
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_, err = w.Write(body)
	return err
}

// Middleware wraps an http.Handler.
type Middleware = func(http.Handler) http.Handler

// Chain wraps h so that the first middleware is the outermost.
func Chain(h http.Handler, middleware ...Middleware) http.Handler {
	for _, m := range slices.Backward(middleware) {
		h = m(h)
	}
	return h
}

// PathPrefix applies middleware only when the request's URL.Path starts
// with prefix. Include a trailing slash to match a subtree.
func PathPrefix(prefix string, middleware Middleware) Middleware {
	return func(next http.Handler) http.Handler {
		wrapped := middleware(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasPrefix(r.URL.Path, prefix) {
				wrapped.ServeHTTP(w, r)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// Recover logs a handler panic with its stack and writes a 500 problem if the
// response has not started. It aborts partial responses and re-panics http.ErrAbortHandler. A nil logger
// uses slog.Default.
func Recover(logger *slog.Logger) Middleware {
	return func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			response := trackResponse(w)
			if p := errs.Recover(func() { h.ServeHTTP(response, r) }); p != nil {
				if errors.Is(p, http.ErrAbortHandler) {
					panic(http.ErrAbortHandler)
				}
				log := logger
				if log == nil {
					log = slog.Default()
				}
				log.LogAttrs(r.Context(), slog.LevelError, "http handler panic",
					slog.String("method", r.Method), slog.String("path", r.URL.Path), slog.Any("panic", p))
				if response.started {
					panic(http.ErrAbortHandler)
				}
				WriteError(response, r, requestStatus(http.StatusInternalServerError))
			}
		})
	}
}
