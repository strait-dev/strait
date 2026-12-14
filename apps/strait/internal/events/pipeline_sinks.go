package events

import (
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/store"
)

// The capture triggers announce a pipeline run or step change in the transaction
// that makes it, so what follows from the change is built here and not by
// whoever made it: it survives a crash and covers every writer.

const (
	topicPipelineRunCreated      = "pipeline_run.created"
	topicPipelineRunStateChanged = "pipeline_run.state_changed"
	topicStepRunCreated          = "pipeline_step_run.created"
	topicStepRunStateChanged     = "pipeline_step_run.state_changed"

	// pipelineStatusType is the type a pipeline webhook payload has always had.
	// The event type a subscription asks for is not in the payload.
	pipelineStatusType = "pipeline_status_change"
)

// pipelineRunPayload is the payload of a pipeline run event.
type pipelineRunPayload struct {
	PipelineRunID string                   `json:"pipeline_run_id"`
	PipelineID    string                   `json:"pipeline_id"`
	State         domain.PipelineRunStatus `json:"state"`
	From          domain.PipelineRunStatus `json:"from"`
	TriggeredBy   string                   `json:"triggered_by"`
	CreatedAt     *time.Time               `json:"created_at"`
	StartedAt     *time.Time               `json:"started_at"`
	FinishedAt    *time.Time               `json:"finished_at"`
}

// pipelineStepPayload is the payload of a pipeline step run event.
type pipelineStepPayload struct {
	StepRunID     string               `json:"step_run_id"`
	PipelineRunID string               `json:"pipeline_run_id"`
	PipelineID    string               `json:"pipeline_id"`
	StepRef       string               `json:"step_ref"`
	State         domain.StepRunStatus `json:"state"`
	Attempt       int                  `json:"attempt"`
	CreatedAt     *time.Time           `json:"created_at"`
	StartedAt     *time.Time           `json:"started_at"`
	FinishedAt    *time.Time           `json:"finished_at"`
}

// pipelineWebhookPayload declares its fields in the order of their keys, as the
// run payloads do. Reason is kept for receivers that expect the key; the
// transition itself is in From and To.
type pipelineWebhookPayload struct {
	From          string    `json:"from"`
	ProjectID     string    `json:"project_id"`
	Reason        string    `json:"reason"`
	Timestamp     time.Time `json:"timestamp"`
	To            string    `json:"to"`
	Type          string    `json:"type"`
	PipelineID    string    `json:"pipeline_id"`
	PipelineRunID string    `json:"pipeline_run_id"`
}

// decodePipelineRun reads a pipeline run entering a state, in a project. It
// reports false for any other event, a deletion included.
func decodePipelineRun(event store.OutboxEvent) (pipelineRunPayload, bool) {
	var run pipelineRunPayload
	switch event.Topic {
	case topicPipelineRunCreated, topicPipelineRunStateChanged:
	default:
		return run, false
	}
	if event.ProjectID == uuid.Nil.String() {
		return run, false
	}
	if err := json.Unmarshal(event.Payload, &run); err != nil || run.PipelineRunID == "" {
		return run, false
	}
	return run, true
}

// firstOutcome reports whether the run reached a final state for the first time.
// Compensating a failed run ends it a second time, which would count it twice.
func (p pipelineRunPayload) firstOutcome() bool {
	return p.State.IsTerminal() && p.From != domain.WfStatusCompensating
}

// pipelineWebhookType is the event type a subscription asks for to hear that a
// pipeline run reached the state.
func pipelineWebhookType(state domain.PipelineRunStatus) (string, bool) {
	switch state {
	case domain.WfStatusCompleted:
		return domain.WebhookEventPipelineCompleted, true
	case domain.WfStatusFailed, domain.WfStatusTimedOut, domain.WfStatusCanceled,
		domain.WfStatusCompensated, domain.WfStatusCompensationFailed:
		return domain.WebhookEventPipelineFailed, true
	default:
		return "", false
	}
}

func pipelineHooks(targets []store.OutboxWebhookTarget, state domain.PipelineRunStatus) []hookMatch {
	eventType, ok := pipelineWebhookType(state)
	if !ok {
		return nil
	}
	var matches []hookMatch
	for _, target := range targets {
		if domain.SubscribedTo(target.EventTypes, eventType) {
			matches = append(matches, hookMatch{target: target, eventType: eventType})
		}
	}
	return matches
}

// pipelineWebhookRows builds one delivery per subscription that asks to hear of
// the pipeline run's new state.
func (r *Relay) pipelineWebhookRows(e *batchEvent, due time.Time) ([]store.OutboxWebhookDelivery, error) {
	if len(e.hooks) == 0 {
		return nil, nil
	}
	payload, err := json.Marshal(pipelineWebhookPayload{
		From:          string(e.pipeline.From),
		ProjectID:     e.event.ProjectID,
		Timestamp:     e.event.CreatedAt.UTC(),
		To:            string(e.pipeline.State),
		Type:          pipelineStatusType,
		PipelineID:    e.pipeline.PipelineID,
		PipelineRunID: e.pipeline.PipelineRunID,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal webhook payload: %w", err)
	}
	rows := make([]store.OutboxWebhookDelivery, 0, len(e.hooks))
	for _, hook := range e.hooks {
		rows = append(rows, store.OutboxWebhookDelivery{
			Delivery:  r.webhookDelivery(e.event, hook.target, payload, due),
			EventType: hook.eventType,
			ChangedAt: e.event.CreatedAt,
		})
	}
	return rows, nil
}

func pipelineRunRecord(event store.OutboxEvent, run pipelineRunPayload) clickhouse.PipelineRunAnalyticsRecord {
	return clickhouse.PipelineRunAnalyticsRecord{
		PipelineRunID: run.PipelineRunID,
		PipelineID:    run.PipelineID,
		ProjectID:     event.ProjectID,
		Status:        string(run.State),
		TriggeredBy:   run.TriggeredBy,
		DurationMs:    elapsedMs(run.StartedAt, run.FinishedAt, event.CreatedAt),
		CreatedAt:     createdOr(run.CreatedAt, event.CreatedAt),
		StartedAt:     run.StartedAt,
		FinishedAt:    run.FinishedAt,
	}
}

// decodeRanStep reads a step that ran reaching a final state. A step that never
// started, a skipped one among them, has no duration to report.
func decodeRanStep(event store.OutboxEvent) (pipelineStepPayload, bool) {
	var step pipelineStepPayload
	switch event.Topic {
	case topicStepRunCreated, topicStepRunStateChanged:
	default:
		return step, false
	}
	if event.ProjectID == uuid.Nil.String() {
		return step, false
	}
	if err := json.Unmarshal(event.Payload, &step); err != nil || step.StepRunID == "" {
		return step, false
	}
	return step, step.State.IsTerminal() && step.StartedAt != nil
}

// stepRecord is the analytics row of a finished step. The error is what was read
// about the step run, when its pipeline run is in the event's project.
func stepRecord(event store.OutboxEvent, step pipelineStepPayload, stepError store.OutboxStepError) clickhouse.PipelineStepAnalyticsRecord {
	record := clickhouse.PipelineStepAnalyticsRecord{
		StepRunID:     step.StepRunID,
		PipelineRunID: step.PipelineRunID,
		PipelineID:    step.PipelineID,
		ProjectID:     event.ProjectID,
		StepRef:       step.StepRef,
		Status:        string(step.State),
		DurationMs:    elapsedMs(step.StartedAt, step.FinishedAt, event.CreatedAt),
		Attempt:       uint8(min(max(step.Attempt, 0), math.MaxUint8)),
		CreatedAt:     createdOr(step.CreatedAt, event.CreatedAt),
		StartedAt:     step.StartedAt,
		FinishedAt:    step.FinishedAt,
	}
	if stepError.ProjectID == event.ProjectID {
		record.Error = stepError.Error
	}
	return record
}

// elapsedMs is the time from the start to the finish, or to the change itself
// for a row whose writer set no finish time.
func elapsedMs(started, finished *time.Time, changed time.Time) uint64 {
	if finished != nil {
		changed = *finished
	}
	if started == nil || !changed.After(*started) {
		return 0
	}
	return uint64(changed.Sub(*started).Milliseconds()) //nolint:gosec // positive by the After check.
}

func createdOr(created *time.Time, fallback time.Time) time.Time {
	if created == nil {
		return fallback
	}
	return *created
}
