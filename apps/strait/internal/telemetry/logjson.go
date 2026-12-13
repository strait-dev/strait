package telemetry

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/trace"
)

// LogMaxValueBytes caps one log message or string value. Longer text is cut at
// a rune boundary and ends with a marker that says how much was removed.
const LogMaxValueBytes = 8 * 1024

// NewJSONLogHandler returns the production log handler: one JSON object per
// line with level, message, UTC time, service and stage, plus trace_id and
// span_id when the logging call carries a context with a valid span (use the
// slog.*Context functions). Control characters in messages and string values
// are written as visible escapes so user-controlled text cannot forge a line
// or drive a terminal, and oversized text is cut.
func NewJSONLogHandler(w io.Writer, level slog.Leveler, service, stage string) slog.Handler {
	inner := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: sanitizeLogAttr,
	}).WithAttrs([]slog.Attr{
		slog.String("service", service),
		slog.String("stage", stage),
	})
	return traceLogHandler{Handler: inner}
}

type traceLogHandler struct {
	slog.Handler
}

func (h traceLogHandler) Handle(ctx context.Context, r slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r.AddAttrs(
			slog.String("trace_id", sc.TraceID().String()),
			slog.String("span_id", sc.SpanID().String()),
		)
	}
	return h.Handler.Handle(ctx, r)
}

func (h traceLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return traceLogHandler{Handler: h.Handler.WithAttrs(attrs)}
}

func (h traceLogHandler) WithGroup(name string) slog.Handler {
	return traceLogHandler{Handler: h.Handler.WithGroup(name)}
}

func sanitizeLogAttr(_ []string, a slog.Attr) slog.Attr {
	switch a.Value.Kind() {
	case slog.KindTime:
		a.Value = slog.TimeValue(a.Value.Time().UTC().Truncate(time.Microsecond))
	case slog.KindString:
		a.Value = slog.StringValue(SanitizeLogText(a.Value.String()))
	case slog.KindAny:
		if err, ok := a.Value.Any().(error); ok && err != nil {
			a.Value = slog.StringValue(SanitizeLogText(err.Error()))
		}
	case slog.KindBool, slog.KindDuration, slog.KindFloat64, slog.KindInt64, slog.KindUint64, slog.KindGroup, slog.KindLogValuer:
		// Not free text; the JSON handler encodes these safely.
	}
	return a
}

// SanitizeLogText escapes control characters as \xNN (newline, carriage return
// and tab as \n, \r and \t) and cuts the text at LogMaxValueBytes.
func SanitizeLogText(s string) string {
	var truncated int
	if len(s) > LogMaxValueBytes {
		cut := LogMaxValueBytes
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		truncated = len(s) - cut
		s = s[:cut]
	}
	if strings.IndexFunc(s, isLogControl) >= 0 {
		var b strings.Builder
		b.Grow(len(s) + 16)
		for _, r := range s {
			switch {
			case r == '\n':
				b.WriteString(`\n`)
			case r == '\r':
				b.WriteString(`\r`)
			case r == '\t':
				b.WriteString(`\t`)
			case isLogControl(r):
				fmt.Fprintf(&b, `\x%02x`, r)
			default:
				b.WriteRune(r)
			}
		}
		s = b.String()
	}
	if truncated > 0 {
		s += fmt.Sprintf("...[truncated %d bytes]", truncated)
	}
	return s
}

func isLogControl(r rune) bool {
	return r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0)
}
