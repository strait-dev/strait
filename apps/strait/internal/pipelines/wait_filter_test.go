package pipelines

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/eventfilter"
)

func TestEmitEventIfConfiguredAppliesTheWaitFilter(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		output   string
		resolved bool
	}{
		{name: "TRIG-076 a step output the wait's filter matches resolves it", output: `{"state":"paid"}`, resolved: true},
		{name: "TRIG-076 a step output the wait's filter rejects leaves it waiting", output: `{"state":"open"}`},
		{name: "TRIG-076 a step without output leaves a filtered wait waiting"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var resolved bool
			cb := newTestCallback(&mockCallbackStore{
				getEventTriggerByEventKeyFn: func(context.Context, string) (*domain.EventTrigger, error) {
					return &domain.EventTrigger{
						ID: "evt-1", EventKey: "order", ProjectID: "proj-1", SourceType: domain.EventSourceJobRun,
						JobRunID: "run-waiting", Status: domain.EventTriggerStatusWaiting,
						FilterExpr: json.RawMessage(`{"eq":[["state","paid"]]}`),
					}, nil
				},
				updateEventTriggerStatusFn: func(context.Context, string, string, json.RawMessage, *time.Time, string) error {
					resolved = true
					return nil
				},
				updateRunStatusFn: func(context.Context, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
					return nil
				},
			}).WithWaitFilter(eventfilter.Eval)
			stepRun := &domain.PipelineStepRun{ID: "sr-1", StepRef: "emitter"}
			if tc.output != "" {
				stepRun.Output = json.RawMessage(tc.output)
			}

			cb.emitEventIfConfigured(context.Background(), stepRun,
				&domain.PipelineStep{StepRef: "emitter", EventEmitKey: "order"},
				&domain.PipelineRun{ID: "wr-1", PipelineID: "wf-1", ProjectID: "proj-1"})

			assert.Equal(t, tc.resolved, resolved)
		})
	}
}

func TestWaitForEventStepCarriesItsFilter(t *testing.T) {
	t.Parallel()
	var created *domain.EventTrigger
	engine := NewPipelineEngine(&mockEngineStore{
		updateStepRunStatusFn: func(context.Context, string, domain.StepRunStatus, map[string]any) error { return nil },
		createEventTriggerFn: func(_ context.Context, trigger *domain.EventTrigger) error {
			created = trigger
			return nil
		},
	}, &mockEngineQueue{}, slog.Default())

	t.Run("TRIG-076 the wait of a step carries the step's filter", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, engine.startStep(context.Background(),
			&domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "wait", Status: domain.StepPending},
			&domain.PipelineStep{
				StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "order:1",
				EventFilterExpr: json.RawMessage(`{"has":["state"]}`),
			},
			&domain.PipelineRun{ID: "wr-1", ProjectID: "proj-1", Payload: json.RawMessage(`{}`)}, nil))

		require.NotNil(t, created)
		assert.JSONEq(t, `{"has":["state"]}`, string(created.FilterExpr))
	})
}
