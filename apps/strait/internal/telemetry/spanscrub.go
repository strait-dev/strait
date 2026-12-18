package telemetry

import (
	"context"
	"net/url"
	"strings"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"strait/internal/domain"
)

const (
	// redactedSpanValue stands for a value that is not an id, a size or a state.
	redactedSpanValue = "[REDACTED]"
	// maxSpanValueBytes is the longest text an attribute keeps. Ids, states, routes and hosts are shorter.
	maxSpanValueBytes = 256
)

// scrubbingExporter is the last step before a span leaves the process. It keeps the attributes of the span
// table, under their exported names and with ids in their public form, and removes every text that a customer may
// have written: an error message, a status description, the path and query of a URL. A hidden field has no mark that
// tells it from other text, so no free text passes.
type scrubbingExporter struct {
	sdktrace.SpanExporter
}

func (e scrubbingExporter) ExportSpans(ctx context.Context, batch []sdktrace.ReadOnlySpan) error {
	scrubbed := make([]sdktrace.ReadOnlySpan, len(batch))
	for i, span := range batch {
		scrubbed[i] = scrubSpan(span)
	}
	return e.SpanExporter.ExportSpans(ctx, scrubbed)
}

// scrubbedSpan is a span as it leaves the process.
type scrubbedSpan struct {
	sdktrace.ReadOnlySpan

	attributes []attribute.KeyValue
	events     []sdktrace.Event
	links      []sdktrace.Link
	status     sdktrace.Status
}

func (s scrubbedSpan) Attributes() []attribute.KeyValue { return s.attributes }
func (s scrubbedSpan) Events() []sdktrace.Event         { return s.events }
func (s scrubbedSpan) Links() []sdktrace.Link           { return s.links }
func (s scrubbedSpan) Status() sdktrace.Status          { return s.status }

func scrubSpan(span sdktrace.ReadOnlySpan) sdktrace.ReadOnlySpan {
	out := scrubbedSpan{ReadOnlySpan: span, attributes: scrubSpanAttributes(span.Attributes())}
	if events := span.Events(); len(events) > 0 {
		out.events = make([]sdktrace.Event, len(events))
		for i, event := range events {
			event.Attributes = scrubSpanAttributes(event.Attributes)
			out.events[i] = event
		}
	}
	if links := span.Links(); len(links) > 0 {
		out.links = make([]sdktrace.Link, len(links))
		for i, link := range links {
			link.Attributes = scrubSpanAttributes(link.Attributes)
			out.links[i] = link
		}
	}
	out.status = sdktrace.Status{Code: span.Status().Code}
	if out.status.Code == codes.Error {
		for _, attr := range out.attributes {
			if attr.Key == SpanKeyErrorCode {
				out.status.Description = attr.Value.AsString()
			}
		}
	}
	return out
}

func scrubSpanAttributes(attrs []attribute.KeyValue) []attribute.KeyValue {
	if len(attrs) == 0 {
		return nil
	}
	out := make([]attribute.KeyValue, 0, len(attrs))
	for _, attr := range attrs {
		rule, ok := LookupSpanKey(string(attr.Key))
		if !ok {
			continue
		}
		value := attr.Value
		switch value.Type() {
		case attribute.BOOL, attribute.INT64, attribute.FLOAT64:
		case attribute.STRING:
			if value.AsString() == "" {
				continue
			}
			value = attribute.StringValue(scrubSpanText(rule, value.AsString()))
		default:
			// No key of the table holds a list.
			continue
		}
		out = append(out, attribute.KeyValue{Key: attribute.Key(rule.Name), Value: value})
	}
	return out
}

func scrubSpanText(rule SpanAttribute, text string) string {
	if rule.Text {
		return ScrubSecrets(text)
	}
	if rule.ID != "" {
		if id, err := uuid.Parse(text); err == nil {
			if public, err := domain.EncodeID(rule.ID, id); err == nil {
				return public
			}
		}
	}
	if strings.Contains(text, "://") {
		u, err := url.Parse(text)
		if err != nil || u.Host == "" {
			return redactedSpanValue
		}
		text = u.Scheme + "://" + u.Host
	}
	if len(text) > maxSpanValueBytes || !isSpanWord(text) {
		return redactedSpanValue
	}
	return ScrubSecrets(text)
}

// isSpanWord reports whether text has only the characters of ids, states, times, hosts and routes. The characters of
// a sentence, a JSON document, an email address and a query string are not among them.
func isSpanWord(text string) bool {
	for i := range len(text) {
		c := text[i]
		switch {
		case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		case strings.IndexByte("._:/+-{}*[]", c) >= 0:
		default:
			return false
		}
	}
	return true
}
