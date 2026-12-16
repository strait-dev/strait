package workflows

import (
	"context"
	"errors"
	"sync"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
	"strait/internal/store"
)

// The counters of the alerts of operations/workflow-code-changed.mdx and operations/workflow-save-refusals.mdx.

// Outcomes of a step save that are not a refusal code.
const (
	saveOutcomeSaved = "saved"
	// saveOutcomeError is a save that failed for a reason that says nothing about the rows: the client sends it
	// again.
	saveOutcomeError = "error"
	// saveOutcomeOther is a refusal whose code the protocol does not have, so the label stays bounded.
	saveOutcomeOther = "other"
)

type workflowInstruments struct {
	saves       metric.Int64Counter
	codeChanged metric.Int64Counter
}

var (
	workflowInstrumentsOnce sync.Once
	instruments             workflowInstruments
)

func workflowMetrics() *workflowInstruments {
	workflowInstrumentsOnce.Do(func() {
		meter := otel.Meter("strait/workflows")
		instruments.saves, _ = meter.Int64Counter("strait_workflow_step_saves_total",
			metric.WithDescription("Step saves of workflow calls, by outcome: saved, error, or the code of the refusal"))
		instruments.codeChanged, _ = meter.Int64Counter("strait_workflow_runs_code_changed_total",
			metric.WithDescription("Workflow runs ended in the dead letter queue because their code no longer matches their saved steps"))
	})
	return &instruments
}

// saveOutcome names the outcome of a save that returned err.
func saveOutcome(err error) string {
	if err == nil {
		return saveOutcomeSaved
	}
	refusal, ok := errors.AsType[*ProtocolError](err)
	if !ok {
		return saveOutcomeError
	}
	if _, known := codeStatus[refusal.Code]; !known {
		return saveOutcomeOther
	}
	return refusal.Code
}

// recordSave counts one save by its outcome.
func recordSave(ctx context.Context, err error) {
	workflowMetrics().saves.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", saveOutcome(err))))
}

// recordCallEnd counts a run that the end of a call moved to the dead letter queue as code_changed. The zero move
// of a call that no longer held the run counts nothing.
func recordCallEnd(ctx context.Context, move store.WorkflowCallMove) {
	if endedCodeChanged(move) {
		workflowMetrics().codeChanged.Add(ctx, 1)
	}
}

// endedCodeChanged reports whether the move ended the run as code_changed.
func endedCodeChanged(move store.WorkflowCallMove) bool {
	return move.To == domain.RunStateDeadLetter && move.Reason == domain.FailureReasonCodeChanged
}
