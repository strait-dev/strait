//go:build integration

package workflows_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"strait/internal/telemetry"
	"strait/internal/testutil/telemetrytest"
)

// OBS-014: the work of a step has one span. A client that crashed before it read the answer sends the save again, and
// the next call reads the result from the journal: neither is a second span of the work, and the read has a span
// with replay=true that links to the first.
//
// Not parallel: the recorder replaces the globals.
func TestOBS014_AReplayedStepLinksToTheSpanOfItsWork(t *testing.T) {
	rec := telemetrytest.Install(t, sdktrace.WithIDGenerator(telemetry.NewSpanIDGenerator()))
	const trace = "4bf92f3577b34da6a3ce929d0e0e4736"
	s := newStepResults(t)
	caller := s.claimed(t, resultTrace(t))
	caller.Traceparent = "00-" + trace + "-00f067aa0ba902b7-01"

	first, err := s.save(t, caller, "charge", json.RawMessage(`{"id":"ch_1"}`))
	require.NoError(t, err)
	require.True(t, first.Saved[0].Fresh)
	again, err := s.save(t, caller, "charge", json.RawMessage(`{"id":"ch_1"}`))
	require.NoError(t, err)
	require.False(t, again.Saved[0].Fresh)
	work := rec.Span(telemetry.SpanWorkflowStep)
	assert.Equal(t, trace, work.SpanContext().TraceID().String())

	caller.Traceparent = "00-" + trace + "-00f067aa0ba902b8-01"
	_, err = s.saver.ReadSteps(t.Context(), caller, "", nil)
	require.NoError(t, err)
	recorded := rec.SpansNamed(telemetry.SpanWorkflowStep)
	require.Len(t, recorded, 2)
	replay := recorded[1]
	marked, _ := telemetrytest.Attribute(replay, telemetry.SpanKeyReplay)
	assert.True(t, marked.AsBool())
	assert.Equal(t, trace, replay.SpanContext().TraceID().String())
	assert.Equal(t, "00f067aa0ba902b8", replay.Parent().SpanID().String(), "the replay is under the call that reads")
	require.Len(t, replay.Links(), 1)
	assert.Equal(t, work.SpanContext().TraceID(), replay.Links()[0].SpanContext.TraceID())
	assert.Equal(t, work.SpanContext().SpanID(), replay.Links()[0].SpanContext.SpanID())
}
