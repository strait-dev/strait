package events

import (
	"encoding/json"
	"fmt"
	"math"
	"time"

	"github.com/samber/lo"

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
	topicPipelineRunUndoChanged  = "pipeline_run.undo_changed"
	topicStepRunCreated          = "pipeline_step_run.created"
	topicStepRunStateChanged     = "pipeline_step_run.state_changed"

	// pipelineStatusType is the type a pipeline webhook payload has always had.
	// The event type a subscription asks for is not in the payload.
	pipelineStatusType = "pipeline_status_change"
	// pipelineUndoType is the type of the payload that tells how an undo ended.
	pipelineUndoType = "pipeline_undo_change"
)

// pipelineRunPayload is the payload of a pipeline run event.
type pipelineRunPayload struct {
	PipelineRunID string                   `json:"pipeline_run_id"`
	PipelineID    string                   `json:"pipeline_id"`
	State         domain.PipelineRunStatus `json:"state"`
	From          domain.PipelineRunStatus `json:"from"`
	TriggeredBy   string                   `json:"triggered_by"`
	UndoState     domain.UndoState         `json:"undo_state"`
	FailureReason domain.FailureReason     `json:"failure_reason"`
	CreatedAt     *time.Time               `json:"created_at"`
	StartedAt     *time.Time               `json:"started_at"`
	FinishedAt    *time.Time               `json:"finished_at"`
	// undoChange says that the undo of the run moved and not the run itself.
	undoChange bool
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
// transition itself is in From and To, which the end of an undo does not have: the
// run stays as it ended.
type pipelineWebhookPayload struct {
	EventID       string    `json:"event_id,omitempty"`
	FailureReason string    `json:"failure_reason,omitempty"`
	From          string    `json:"from"`
	ProjectID     string    `json:"project_id"`
	Reason        string    `json:"reason"`
	Seq           int64     `json:"seq"`
	Timestamp     time.Time `json:"timestamp"`
	To            string    `json:"to"`
	Type          string    `json:"type"`
	UndoState     string    `json:"undo_state,omitempty"`
	Version       int       `json:"version"`
	PipelineID    string    `json:"pipeline_id"`
	PipelineRunID string    `json:"pipeline_run_id"`
}

// decodePipelineRun reads a pipeline run, or its undo, entering a state, in a project. It
// reports false for any other event, a deletion included.
func decodePipelineRun(event store.OutboxEvent) (pipelineRunPayload, bool) {
	switch event.Topic {
	case topicPipelineRunCreated, topicPipelineRunStateChanged, topicPipelineRunUndoChanged:
	default:
		return pipelineRunPayload{}, false
	}
	if event.ProjectID == nilUUID {
		return pipelineRunPayload{}, false
	}
	var run pipelineRunPayload
	if err := json.Unmarshal(event.Payload, &run); err != nil || run.PipelineRunID == "" {
		return pipelineRunPayload{}, false
	}
	run.undoChange = event.Topic == topicPipelineRunUndoChanged
	return run, true
}

// ended reports whether the event is the run reaching its final state, which it does once.
func (p pipelineRunPayload) ended() bool { return !p.undoChange && p.State.IsTerminal() }

// webhookType is the event type a subscription asks for to hear of this change of a pipeline run.
func (p pipelineRunPayload) webhookType() (string, bool) {
	if p.undoChange {
		switch p.UndoState {
		case domain.UndoDone:
			return domain.WebhookEventUndoCompleted, true
		case domain.UndoFailed:
			return domain.WebhookEventUndoFailed, true
		default:
			return "", false
		}
	}
	switch p.State {
	case domain.WfStatusCompleted:
		return domain.WebhookEventPipelineCompleted, true
	case domain.WfStatusFailed, domain.WfStatusTimedOut, domain.WfStatusCanceled:
		return domain.WebhookEventPipelineFailed, true
	default:
		return "", false
	}
}

func pipelineHooks(targets []store.OutboxWebhookTarget, run pipelineRunPayload) []hookMatch {
	eventType, ok := run.webhookType()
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
// the pipeline run's new state or of the end of its undo.
func (r *Relay) pipelineWebhookRows(e *batchEvent, due time.Time) ([]store.OutboxWebhookDelivery, error) {
	if len(e.hooks) == 0 {
		return nil, nil
	}
	payload, err := json.Marshal(pipelineWebhookPayload{
		EventID:       domain.PublicEventID(e.event.ID),
		FailureReason: string(e.pipeline.FailureReason),
		From:          string(e.pipeline.From),
		ProjectID:     e.event.ProjectID,
		Seq:           e.event.Seq,
		Timestamp:     e.event.CreatedAt.UTC(),
		To:            string(e.pipeline.State),
		Type:          lo.Ternary(e.pipeline.undoChange, pipelineUndoType, pipelineStatusType),
		UndoState:     string(e.pipeline.UndoState),
		Version:       e.event.Version,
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
		EnvironmentID: event.EnvironmentID,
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
	switch event.Topic {
	case topicStepRunCreated, topicStepRunStateChanged:
	default:
		return pipelineStepPayload{}, false
	}
	if event.ProjectID == nilUUID {
		return pipelineStepPayload{}, false
	}
	var step pipelineStepPayload
	if err := json.Unmarshal(event.Payload, &step); err != nil || step.StepRunID == "" {
		return pipelineStepPayload{}, false
	}
	return step, step.State.IsTerminal() && step.StartedAt != nil
}

// stepRecord is the analytics row of a finished step. The environment and the
// error are what was read about the step run, when its pipeline run is in the
// event's project.
func stepRecord(event store.OutboxEvent, step pipelineStepPayload, stored store.OutboxStepRun) clickhouse.PipelineStepAnalyticsRecord {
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
	if stored.ProjectID == event.ProjectID {
		record.EnvironmentID = stored.EnvironmentID
		// A step that failed, was retried and completed still holds the error of the failed try.
		if step.State != domain.StepCompleted {
			record.Error = stored.Error
		}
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
