package workers

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/telemetry"
	"strait/internal/testutil/telemetrytest"
	workerv1 "strait/internal/workers/proto/workerv1"
	"strait/internal/workers/protocol"
)

// OBS-043: every message the gateway handles has a span of the table, or a reason to have none.
func TestOBS043_EveryWorkerMessageHasASpanOrAReason(t *testing.T) {
	t.Parallel()
	for _, rule := range protocol.WorkerMessageRules() {
		kind := workerMessageKind(rule.Message)
		name, hasSpan := workerMessageSpans[kind]
		reason, exempt := workerMessagesWithoutSpan[kind]
		if hasSpan {
			assert.True(t, telemetry.KnownSpanName(name), name)
			assert.False(t, exempt, "%s has a span and a reason to have none", kind)
			continue
		}
		if rule.Registered == protocol.ActionHandle {
			assert.NotEmpty(t, reason, "%s is handled with no span and no reason", kind)
		}
	}
}

// OBS-043: the messages about a run are in the trace its assignment carried, also after the worker names it by its
// public id.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS043_AMessageAboutARunIsInItsTrace(t *testing.T) {
	const (
		trace  = "4bf92f3577b34da6a3ce929d0e0e4736"
		public = "run_01h455vb4pex5vsknk084sn02q"
	)
	runID := internalRunID(public)
	registry := NewConnectionRegistry()
	sendCh := make(chan *workerv1.ServerMessage, 8)
	registerDispatchTestWorker(t, registry, sendCh)
	require.NoError(t, registry.deliver(&store.GatewayTask{ID: "a1", RunID: runID, ProjectID: "proj-a", WorkerID: "w1", Call: domain.WorkerCall{
		Trace: map[string]string{"traceparent": "00-" + trace + "-00f067aa0ba902b7-01"},
	}}, callSigning{}, &workerv1.ServerMessage{Payload: &workerv1.ServerMessage_TaskAssignment{TaskAssignment: &workerv1.TaskAssignment{}}}))
	svc := &workerService{registry: registry, stepSaver: &fakeStreamStepSaver{}}

	for name, send := range map[string]func(){
		telemetry.SpanWorkerStepSave: func() {
			svc.handleStepSave(t.Context(), "w1", "proj-a", &workerv1.StepSave{RunId: public, AssignmentId: "a1", ClaimGeneration: 1, SaveId: 1})
		},
		telemetry.SpanWorkerTaskResult: func() {
			assert.NoError(t, svc.handleTaskResult(t.Context(), "w1", "proj-a", &workerv1.TaskResult{RunId: runID}))
		},
		telemetry.SpanWorkerAck: func() {
			_, span := svc.startMessageSpan(t.Context(), workerMessageAck, "proj-a", "w1", runID)
			span.End()
		},
	} {
		t.Run(name, func(t *testing.T) {
			rec := telemetrytest.Install(t)
			send()
			span := rec.Span(name)
			assert.Equal(t, trace, span.SpanContext().TraceID().String())
			assert.Equal(t, "00f067aa0ba902b7", span.Parent().SpanID().String())
			got, _ := telemetrytest.Attribute(span, telemetry.SpanKeyRunID)
			assert.Equal(t, runID, got.AsString())
			assert.Equal(t, codes.Unset, span.Status().Code)
		})
	}

	registry.workers[workerRegistryKey("proj-a", "w1")].runs.closed(runID)
	assert.Empty(t, registry.traceOf("proj-a", "w1", runID), "a run that ended takes no memory")
}

// OBS-019: what a gateway refuses is expected, and what it could not do is a defect.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS019_ARefusedMessageIsExpected(t *testing.T) {
	for name, tc := range map[string]struct {
		err      error
		code     string
		expected bool
	}{
		"a typed close": {errAPIKeyRevoked, "revoked", true},
		"a refusal":     {refusef(workerv1.ErrorCode_ERROR_CODE_INVALID_MESSAGE, "bad"), "InvalidArgument", true},
		"a defect":      {errors.New("no row"), telemetry.SpanCodeDefect, false},
	} {
		t.Run(name, func(t *testing.T) {
			rec := telemetrytest.Install(t)
			_, span := telemetry.StartSpan(t.Context(), telemetry.SpanWorkerConnect)
			failMessageSpan(span, tc.err)
			span.End()
			got := rec.Span(telemetry.SpanWorkerConnect)
			assert.Equal(t, tc.code, got.Status().Description)
			expected, _ := telemetrytest.Attribute(got, telemetry.SpanKeyErrorExpected)
			assert.Equal(t, tc.expected, expected.AsBool())
		})
	}
}
