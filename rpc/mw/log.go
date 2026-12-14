package mw

import (
	"context"
	"log/slog"
	"time"

	"github.com/luminyra/trans/rpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// LogConfig controls what [Log] records.
type LogConfig struct {
	// Level returns the level for a finished call by its status code. Nil
	// means [CodeLevel].
	Level func(codes.Code) slog.Level
	// Quiet writes only the records whose level is above Info, those of
	// calls that warn or fail, for a program that keeps no access log.
	Quiet bool
}

// CodeLevel is the default [LogConfig.Level]: Debug for a call that
// succeeded; Error for a fault of the server (Unknown, Internal, DataLoss,
// Unavailable); Warn for DeadlineExceeded; and Info for the rest, such as
// InvalidArgument or NotFound, which are the server working as designed.
func CodeLevel(code codes.Code) slog.Level {
	switch code {
	case codes.OK:
		return slog.LevelDebug
	case codes.Unknown, codes.Internal, codes.DataLoss, codes.Unavailable:
		return slog.LevelError
	case codes.DeadlineExceeded:
		return slog.LevelWarn
	default:
		return slog.LevelInfo
	}
}

// Log writes one record per finished call, unary or streaming, with
// rpc.method, rpc.code, duration and, for a failed call, the error the
// handler returned. That error is the one inside the server, before
// [rpc.Public] filters it for the client, so the log keeps the cause the
// client never sees. Requests and responses are never logged: they can hold
// passwords and tokens.
//
// Records are logged with the call's context, so a handler that adds trace
// IDs or the caller's identity from the context, such as one from
// github.com/luminyra/obs/telemetry, puts them on every record. Place Log
// after the middleware that identifies the caller, so that it sees the
// identity, and before the middleware that may reject the call, so that
// rejections are logged too. A call that [Authenticate] or [Identify]
// rejects is logged only by a Log placed before them, whose records then
// lack the identity; their errors keep the verifier's cause for that log.
func Log(logger *slog.Logger, cfg LogConfig) Server {
	if logger == nil {
		logger = slog.Default()
	}
	levelOf := cfg.Level
	if levelOf == nil {
		levelOf = CodeLevel
	}
	return wrapServer(func(ctx context.Context, method string, _ bool, next func(context.Context) error) error {
		start := time.Now()
		err := next(ctx)
		code := status.Code(rpc.Public(err))
		level := levelOf(code)
		if cfg.Quiet && level <= slog.LevelInfo || !logger.Enabled(ctx, level) {
			return err
		}
		attrs := []slog.Attr{
			slog.String("rpc.method", method),
			slog.String("rpc.code", code.String()),
			slog.Duration("duration", time.Since(start)),
		}
		if err != nil {
			attrs = append(attrs, slog.Any("error", err))
		}
		logger.LogAttrs(ctx, level, "rpc call", attrs...)
		return err
	})
}
