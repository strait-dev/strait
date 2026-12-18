package telemetry

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
)

// collector keeps the bytes of every export a tracer sends over HTTP.
type collector struct {
	mu   sync.Mutex
	body strings.Builder
}

func (c *collector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.body.Write(body)
	w.Header().Set("Content-Type", "application/x-protobuf")
}

func (c *collector) text() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.body.String()
}

// TestOBS016_NoSecretLeavesInASpan sends spans through the exporter the server installs, and reads the bytes that
// arrive at the collector. It is not parallel: Init sets the global tracer provider.
//
//nolint:paralleltest // Init sets the global tracer provider.
func TestOBS016_NoSecretLeavesInASpan(t *testing.T) {
	const (
		hiddenField = "hidden-field-4111111111111111"
		apiKey      = "strait_live_0123456789abcdefghijklmnop"
		signature   = "c2lnbmF0dXJl"
		pathToken   = "T0PATHTOKEN"
	)
	signedURL := "https://files.example.com/" + pathToken + "/report.pdf?X-Amz-Signature=" + signature
	input := `{"card":"` + hiddenField + `","key":"` + apiKey + `","file":"` + signedURL + `"}`

	got := &collector{}
	server := httptest.NewServer(got)
	t.Cleanup(server.Close)
	provider := otel.GetTracerProvider()
	t.Cleanup(func() { otel.SetTracerProvider(provider) })
	shutdown, err := InitWithOptions(t.Context(), "strait", server.URL, "test", TraceOptions{SampleRate: 1})
	require.NoError(t, err)

	runID := uuid.Must(uuid.NewV7())
	ctx, parent := StartSpan(t.Context(), SpanWorkflowCall)
	_, span := StartSpan(ctx, SpanExecutorExecute, trace.WithAttributes(
		// A key of the table with a value that is no id, size or state.
		attribute.String(SpanKeyRunID, runID.String()),
		attribute.String(SpanKeyEndpoint, signedURL),
		attribute.String(SpanKeyOutcome, input),
		attribute.String(SpanKeyStatus, apiKey),
		attribute.String(SpanKeyMode, "user:"+hiddenField+"@example.com"),
		attribute.Int(SpanKeyAttempt, 3),
		// Keys that are in no table.
		attribute.String("input", input),
		attribute.StringSlice("http.request.header.authorization", []string{"Bearer " + apiKey}),
		attribute.String("http.user_agent", hiddenField),
	), trace.WithLinks(trace.Link{
		SpanContext: parent.SpanContext(), Attributes: []attribute.KeyValue{attribute.String("payload", input)},
	}))
	span.AddEvent("call", trace.WithAttributes(attribute.String("output", input), attribute.Int(SpanKeyStatusCode, 500)))
	span.RecordError(errors.New("endpoint said: " + input))
	span.SetStatus(codes.Error, "post "+signedURL+": "+input)
	span.End()
	_, failed := StartSpan(ctx, SpanDispatchHTTP)
	FailSpan(failed, errors.New("post "+signedURL+": "+input))
	failed.End()
	parent.End()
	require.NoError(t, shutdown(t.Context()))

	sent := got.text()
	for name, secret := range map[string]string{
		"hidden field": hiddenField, "api key": apiKey, "signature": signature, "path of a signed URL": pathToken,
	} {
		assert.NotContains(t, sent, secret, name)
	}
	publicID, err := domain.EncodeID(domain.IDPrefixRun, runID)
	require.NoError(t, err)
	for _, kept := range []string{
		SpanExecutorExecute, SpanKeyRunID, publicID, "https://files.example.com", SpanKeyAttempt, redactedSpanValue,
		"*errors.errorString", SpanCodeDefect, SpanKeyStatusCode,
	} {
		assert.Contains(t, sent, kept)
	}
	assert.NotContains(t, sent, runID.String(), "an id leaves in its public form")
}

// TestOBS015_AKeyLeavesUnderOneName: the code has run.id and run_id, and a trace has only run_id.
func TestOBS015_AKeyLeavesUnderOneName(t *testing.T) {
	t.Parallel()

	id := uuid.Must(uuid.NewV7())
	public, err := domain.EncodeID(domain.IDPrefixProject, id)
	require.NoError(t, err)
	got := scrubSpanAttributes([]attribute.KeyValue{
		attribute.String("project.id", id.String()),
		TenantAttrEnvironmentID.String("staging"),
		attribute.String("run.id", ""),
		attribute.String("http.route", "/v1/jobs/{jobID}/*"),
		attribute.String("from", "2026-12-18T10:00:00+02:00"),
		attribute.Bool("leader", true),
	})
	assert.Equal(t, []attribute.KeyValue{
		attribute.String(SpanKeyProjectID, public),
		attribute.String(SpanKeyEnvironmentID, "staging"),
		attribute.String("http.route", "/v1/jobs/{jobID}/*"),
		attribute.String("from", "2026-12-18T10:00:00+02:00"),
		attribute.Bool("leader", true),
	}, got)
}

func BenchmarkScrubSpan(b *testing.B) {
	id := uuid.Must(uuid.NewV7()).String()
	attrs := []attribute.KeyValue{
		attribute.String("run.id", id), attribute.String("job.id", id), attribute.String("project.id", id),
		attribute.Int("run.attempt", 1), attribute.String("job.endpoint", "https://example.com"), attribute.Int("job.version", 2),
	}
	b.ReportAllocs()
	for b.Loop() {
		scrubSpanAttributes(attrs)
	}
}
