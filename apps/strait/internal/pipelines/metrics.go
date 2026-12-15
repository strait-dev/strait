package pipelines

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/domain"
)

var pipelineMetrics = newPipelineMetrics()

type pipelineRuntimeMetrics struct {
	stepDuration     metric.Float64Histogram
	stepTransitions  metric.Int64Counter
	compensationRuns metric.Int64Counter
	durableWait      metric.Float64Histogram
	activeRuns       metric.Int64UpDownCounter
	timerLag         metric.Float64Histogram
	timerBatch       metric.Int64Histogram
	timersFired      metric.Int64Counter
	unhandledTimers  metric.Int64Gauge
	deadLetters      metric.Int64Counter
}

//nolint:maintidx // one line per instrument; splitting the list would hide one that is missing
func newPipelineMetrics() pipelineRuntimeMetrics {
	meter := otel.Meter("strait/pipeline_runtime")
	stepDuration, _ := meter.Float64Histogram(
		"strait_pipeline_step_duration_seconds",
		metric.WithDescription("Pipeline step duration by kind and outcome"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.5, 1, 5, 30, 60, 300, 900),
	)
	stepTransitions, _ := meter.Int64Counter(
		"strait_pipeline_step_transitions_total",
		metric.WithDescription("Pipeline step status transitions"),
		metric.WithUnit("1"),
	)
	compensationRuns, _ := meter.Int64Counter(
		"strait_pipeline_compensation_runs_total",
		metric.WithDescription("Pipeline compensation runs by outcome"),
		metric.WithUnit("1"),
	)
	durableWait, _ := meter.Float64Histogram(
		"strait_pipeline_durable_wait_duration_seconds",
		metric.WithDescription("Durable pipeline wait duration"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(1, 5, 30, 60, 300, 900, 3600, 21600, 86400),
	)
	activeRuns, _ := meter.Int64UpDownCounter(
		"strait_pipeline_active_runs",
		metric.WithDescription("Active pipeline runs"),
		metric.WithUnit("1"),
	)
	timerLag, _ := meter.Float64Histogram(
		"strait_pipeline_timer_lag_seconds",
		metric.WithDescription("How long after its due time a timer fired"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 5, 30, 300),
	)
	timerBatch, _ := meter.Int64Histogram(
		"strait_pipeline_timer_batch_items",
		metric.WithDescription("Timers fired by one batch transaction"),
		metric.WithUnit("1"),
		metric.WithExplicitBucketBoundaries(1, 5, 10, 25, 50, 100, 250, 500),
	)
	timersFired, _ := meter.Int64Counter(
		"strait_pipeline_timers_fired_total",
		metric.WithDescription("Timers fired by kind and outcome"),
		metric.WithUnit("1"),
	)
	unhandledTimers, _ := meter.Int64Gauge(
		"strait_pipeline_unhandled_timers",
		metric.WithDescription("Due timers of a kind the timer leader does not know, which stay until it does"),
		metric.WithUnit("{timer}"),
	)
	deadLetters, _ := meter.Int64Counter(
		"strait_pipeline_dead_letters_total",
		metric.WithDescription("Pipeline events that used up their retries, by kind"),
		metric.WithUnit("1"),
	)
	return pipelineRuntimeMetrics{
		deadLetters:      deadLetters,
		timerLag:         timerLag,
		timerBatch:       timerBatch,
		timersFired:      timersFired,
		unhandledTimers:  unhandledTimers,
		stepDuration:     stepDuration,
		stepTransitions:  stepTransitions,
		compensationRuns: compensationRuns,
		durableWait:      durableWait,
		activeRuns:       activeRuns,
	}
}

func recordPipelineStepTransition(ctx context.Context, from, to string) {
	if from == "" || to == "" || from == to {
		return
	}
	pipelineMetrics.stepTransitions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("from", from),
		attribute.String("to", to),
	))
}

func recordPipelineStepDuration(ctx context.Context, stepKind, outcome string, startedAt *time.Time, finishedAt time.Time) {
	if startedAt == nil || startedAt.IsZero() {
		return
	}
	if finishedAt.IsZero() {
		finishedAt = time.Now()
	}
	duration := finishedAt.Sub(*startedAt)
	duration = max(duration, 0)
	pipelineMetrics.stepDuration.Record(ctx, duration.Seconds(), metric.WithAttributes(
		attribute.String("step_kind", normalizePipelineStepKind(stepKind)),
		attribute.String("outcome", outcome),
	))
}

func RecordPipelineCompensation(ctx context.Context, outcome string) {
	pipelineMetrics.compensationRuns.Add(ctx, 1, metric.WithAttributes(attribute.String("outcome", outcome)))
}

func recordPipelineDurableWait(ctx context.Context, startedAt *time.Time, finishedAt time.Time) {
	if startedAt == nil || startedAt.IsZero() {
		return
	}
	if finishedAt.IsZero() {
		finishedAt = time.Now()
	}
	duration := finishedAt.Sub(*startedAt)
	duration = max(duration, 0)
	pipelineMetrics.durableWait.Record(ctx, duration.Seconds())
}

func recordPipelineActiveRunDelta(ctx context.Context, delta int64) {
	if delta == 0 {
		return
	}
	pipelineMetrics.activeRuns.Add(ctx, delta)
}

func normalizePipelineStepKind(kind string) string {
	switch kind {
	case string(domain.PipelineStepTypeJob), string(domain.PipelineStepTypeApproval), string(domain.PipelineStepTypeSubPipeline),
		string(domain.PipelineStepTypeWaitForEvent), string(domain.PipelineStepTypeSleep):
		return kind
	case "":
		return labelUnknown
	default:
		return labelUnknown
	}
}

func pipelineStepKind(wc *wfCtx, stepRun *domain.PipelineStepRun) string {
	if wc == nil || stepRun == nil {
		return labelUnknown
	}
	step, ok := wc.stepByRef[stepRun.StepRef]
	if !ok {
		return labelUnknown
	}
	return string(step.StepType)
}

// outcomeSuccess is the outcome label of what ended well.
const outcomeSuccess = "success"

func pipelineStepOutcome(status domain.StepRunStatus) string {
	switch status {
	case domain.StepCompleted:
		return outcomeSuccess
	case domain.StepFailed:
		return "failure"
	case domain.StepSkipped:
		return "skipped"
	case domain.StepCanceled:
		return "canceled"
	default:
		return labelUnknown
	}
}
