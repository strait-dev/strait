package telemetry

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"strait/internal/domain"
	"strait/internal/testutil/telemetrytest"
)

// keptSpans keeps what it was given after a shutdown, which waits for every span.
type keptSpans struct{ *tracetest.InMemoryExporter }

func (keptSpans) Shutdown(context.Context) error { return nil }

// TestOBS019_AnExpectedErrorHasACodeAndADefectAnException: both keep their span when the trace is not sampled.
func TestOBS019_AnExpectedErrorHasACodeAndADefectAnException(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name     string
		err      error
		code     string
		expected bool
	}{
		{"a typed not found", fmt.Errorf("read: %w", &domain.RunNotFoundError{}), (&domain.RunNotFoundError{}).ErrorTag(), true},
		{"an error the customer's code declared", &domain.DeclaredError{}, SpanCodeDeclared, true},
		{"a canceled context", fmt.Errorf("wait: %w", context.Canceled), SpanCodeCanceled, true},
		{"a timeout", context.DeadlineExceeded, SpanCodeTimeout, true},
		{"an unexpected error", errors.New("nil map"), SpanCodeDefect, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			exported := keptSpans{tracetest.NewInMemoryExporter()}
			processor := NewBoundedSpanProcessor(scrubbingExporter{exported}, 8, nil, nil)
			rec := telemetrytest.New(t, sdktrace.WithSampler(NewTraceSampler(0)), sdktrace.WithSpanProcessor(processor))
			_, span := rec.TracerProvider().Tracer("test").Start(t.Context(), SpanExecutorExecute)
			FailSpan(span, tc.err)
			span.End()
			require.NoError(t, processor.Shutdown(t.Context()))

			got := exported.GetSpans()
			require.Len(t, got, 1, "a failed span is exported although its trace is not sampled")
			assert.Equal(t, sdktrace.Status{Code: codes.Error, Description: tc.code}, got[0].Status)
			code, _ := telemetrytest.Attribute(got[0].Snapshot(), SpanKeyErrorCode)
			assert.Equal(t, tc.code, code.AsString())
			expected, ok := telemetrytest.Attribute(got[0].Snapshot(), SpanKeyErrorExpected)
			require.True(t, ok)
			assert.Equal(t, tc.expected, expected.AsBool())
			if tc.expected {
				assert.Empty(t, got[0].Events, "an expected error is no exception")
				return
			}
			require.Len(t, got[0].Events, 1)
			keys := map[string]string{}
			for _, attr := range got[0].Events[0].Attributes {
				keys[string(attr.Key)] = attr.Value.AsString()
			}
			assert.Equal(t, "*errors.errorString", keys["exception.type"])
			assert.Contains(t, keys["exception.stacktrace"], "TestOBS019")
			assert.NotContains(t, keys, "exception.message")
		})
	}
}

// TestOBS019_NoErrorLeavesTheSpanAlone also covers a span that is not recording.
func TestOBS019_NoErrorLeavesTheSpanAlone(t *testing.T) {
	t.Parallel()

	rec := telemetrytest.New(t)
	_, span := rec.TracerProvider().Tracer("test").Start(t.Context(), SpanExecutorExecute)
	FailSpan(span, nil)
	span.End()
	assert.Equal(t, codes.Unset, rec.Span(SpanExecutorExecute).Status().Code)
	FailSpan(trace.SpanFromContext(t.Context()), errors.New("no span"))
}

// TestOBS014_StepSpanIDsAreTheSameInEveryProcess: the id of a step's work comes only from the run, the step and the try.
func TestOBS014_StepSpanIDsAreTheSameInEveryProcess(t *testing.T) {
	t.Parallel()

	key := [16]byte{1, 2, 3}
	first := StepSpanID("run", key, 1)
	require.True(t, first.IsValid())
	assert.Equal(t, first, StepSpanID("run", key, 1))
	assert.NotEqual(t, first, StepSpanID("run", key, 2))
	assert.NotEqual(t, first, StepSpanID("other", key, 1))
	assert.NotEqual(t, first, StepSpanID("run", [16]byte{1, 2}, 1))

	ids := NewSpanIDGenerator()
	traceID, spanID := ids.NewIDs(t.Context())
	assert.True(t, traceID.IsValid())
	assert.True(t, spanID.IsValid())
	next, _ := ids.NewIDs(t.Context())
	assert.NotEqual(t, traceID, next)
	assert.NotEqual(t, spanID, ids.NewSpanID(t.Context(), traceID))
}
