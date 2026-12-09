package trans

import (
	"bufio"
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"slices"
	"strings"

	"github.com/luminyra/errs"
)

// HandlerFunc is an http.Handler that may fail. ServeHTTP writes a returned
// error with WriteError. Once the response starts, it logs the error and
// leaves the response alone.
type HandlerFunc func(http.ResponseWriter, *http.Request) error

func (f HandlerFunc) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	response := trackResponse(w)
	if err := f(response, r); err != nil {
		if response.started {
			slog.Default().LogAttrs(r.Context(), slog.LevelError, "http handler error",
				slog.String("method", r.Method), slog.String("path", r.URL.Path), slog.Any("error", err))
			return
		}
		WriteError(response, r, err)
	}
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
// types, malformed JSON and trailing data. After decoding, it calls
// Validate() error on v when available and returns its error unchanged.
func ReadJSON(r *http.Request, v any) error {
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || !(media == "application/json" || strings.Contains(media, "/") && strings.HasSuffix(media, "+json")) {
		return requestStatus(http.StatusUnsupportedMediaType)
	}
	const limit = 4 << 20
	if r.Body != nil {
		body, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, limit))
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
			return err
		}
		if err == nil && json.Unmarshal(body, v) == nil {
			if validator, ok := v.(interface{ Validate() error }); ok {
				return validator.Validate()
			}
			return nil
		}
	}
	return errs.New("invalid JSON request body", Status(InvalidArgument),
		errs.Public.Attr("request body is not valid JSON"))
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

// Recover logs a handler panic with its stack and writes a 500 problem if the
// response has not started. It re-panics http.ErrAbortHandler. A nil logger
// uses slog.Default.
func Recover(logger *slog.Logger) Middleware {
	return func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			response := trackResponse(w)
			if p := errs.Recover(func() { h.ServeHTTP(response, r) }); p != nil {
				if errors.Unwrap(p) == http.ErrAbortHandler {
					panic(http.ErrAbortHandler)
				}
				log := logger
				if log == nil {
					log = slog.Default()
				}
				log.LogAttrs(r.Context(), slog.LevelError, "http handler panic",
					slog.String("method", r.Method), slog.String("path", r.URL.Path), slog.Any("panic", p))
				if !response.started {
					WriteError(response, r, requestStatus(http.StatusInternalServerError))
				}
			}
		})
	}
}
