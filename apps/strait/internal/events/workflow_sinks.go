package events

import (
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"time"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/store"

	"github.com/google/uuid"
)

// The capture triggers announce a workflow run or step change in the transaction
// that makes it, so what follows from the change is built here and not by
// whoever made it: it survives a crash and covers every writer.

const (
	topicWorkflowRunCreated      = "workflow_run.created"
	topicWorkflowRunStateChanged = "workflow_run.state_changed"
	topicStepRunCreated          = "workflow_step_run.created"
	topicStepRunStateChanged     = "workflow_step_run.state_changed"

	// workflowStatusType is the type a workflow webhook payload has always had.
	// The event type a subscription asks for is not in the payload.
	workflowStatusType = "workflow_status_change"
)

// workflowRunPayload is the payload of a workflow run event.
type workflowRunPayload struct {
	WorkflowRunID string                   `json:"workflow_run_id"`
	WorkflowID    string                   `json:"workflow_id"`
	State         domain.WorkflowRunStatus `json:"state"`
	From          domain.WorkflowRunStatus `json:"from"`
	TriggeredBy   string                   `json:"triggered_by"`
	CreatedAt     *time.Time               `json:"created_at"`
	StartedAt     *time.Time               `json:"started_at"`
	FinishedAt    *time.Time               `json:"finished_at"`
}

// workflowStepPayload is the payload of a workflow step run event.
type workflowStepPayload struct {
	StepRunID     string               `json:"step_run_id"`
	WorkflowRunID string               `json:"workflow_run_id"`
	WorkflowID    string               `json:"workflow_id"`
	StepRef       string               `json:"step_ref"`
	State         domain.StepRunStatus `json:"state"`
	Attempt       int                  `json:"attempt"`
	CreatedAt     *time.Time           `json:"created_at"`
	StartedAt     *time.Time           `json:"started_at"`
	FinishedAt    *time.Time           `json:"finished_at"`
}

// workflowWebhookPayload declares its fields in the order of their keys, as the
// run payloads do. Reason is kept for receivers that expect the key; the
// transition itself is in From and To.
type workflowWebhookPayload struct {
	From          string    `json:"from"`
	ProjectID     string    `json:"project_id"`
	Reason        string    `json:"reason"`
	Timestamp     time.Time `json:"timestamp"`
	To            string    `json:"to"`
	Type          string    `json:"type"`
	WorkflowID    string    `json:"workflow_id"`
	WorkflowRunID string    `json:"workflow_run_id"`
}

// decodeWorkflowRun reads a workflow run entering a state, in a project. It
// reports false for any other event, a deletion included.
func decodeWorkflowRun(event store.OutboxEvent) (workflowRunPayload, bool) {
	var run workflowRunPayload
	switch event.Topic {
	case topicWorkflowRunCreated, topicWorkflowRunStateChanged:
	default:
		return run, false
	}
	if event.ProjectID == uuid.Nil.String() {
		return run, false
	}
	if err := json.Unmarshal(event.Payload, &run); err != nil || run.WorkflowRunID == "" {
		return run, false
	}
	return run, true
}

// firstOutcome reports whether the run reached a final state for the first time.
// Compensating a failed run ends it a second time, which would count it twice.
func (p workflowRunPayload) firstOutcome() bool {
	return p.State.IsTerminal() && p.From != domain.WfStatusCompensating
}

// workflowWebhookType is the event type a subscription asks for to hear that a
// workflow run reached the state.
func workflowWebhookType(state domain.WorkflowRunStatus) (string, bool) {
	switch state {
	case domain.WfStatusCompleted:
		return domain.WebhookEventWorkflowCompleted, true
	case domain.WfStatusFailed, domain.WfStatusTimedOut, domain.WfStatusCanceled,
		domain.WfStatusCompensated, domain.WfStatusCompensationFailed:
		return domain.WebhookEventWorkflowFailed, true
	default:
		return "", false
	}
}

func workflowHooks(targets []store.OutboxWebhookTarget, state domain.WorkflowRunStatus) []hookMatch {
	eventType, ok := workflowWebhookType(state)
	if !ok {
		return nil
	}
	var matches []hookMatch
	for _, target := range targets {
		if slices.Contains(target.EventTypes, eventType) || slices.Contains(target.EventTypes, "*") {
			matches = append(matches, hookMatch{target: target, eventType: eventType})
		}
	}
	return matches
}

// workflowWebhookRows builds one delivery per subscription that asks to hear of
// the workflow run's new state.
func (r *Relay) workflowWebhookRows(e *batchEvent, due time.Time) ([]store.OutboxWebhookDelivery, error) {
	if len(e.hooks) == 0 {
		return nil, nil
	}
	payload, err := json.Marshal(workflowWebhookPayload{
		From:          string(e.workflow.From),
		ProjectID:     e.event.ProjectID,
		Timestamp:     e.event.CreatedAt.UTC(),
		To:            string(e.workflow.State),
		Type:          workflowStatusType,
		WorkflowID:    e.workflow.WorkflowID,
		WorkflowRunID: e.workflow.WorkflowRunID,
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

func workflowRunRecord(event store.OutboxEvent, run workflowRunPayload) clickhouse.WorkflowRunAnalyticsRecord {
	return clickhouse.WorkflowRunAnalyticsRecord{
		WorkflowRunID: run.WorkflowRunID,
		WorkflowID:    run.WorkflowID,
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
func decodeRanStep(event store.OutboxEvent) (workflowStepPayload, bool) {
	var step workflowStepPayload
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
// about the step run, when its workflow run is in the event's project.
func stepRecord(event store.OutboxEvent, step workflowStepPayload, stepError store.OutboxStepError) clickhouse.WorkflowStepAnalyticsRecord {
	record := clickhouse.WorkflowStepAnalyticsRecord{
		StepRunID:     step.StepRunID,
		WorkflowRunID: step.WorkflowRunID,
		WorkflowID:    step.WorkflowID,
		ProjectID:     event.ProjectID,
		StepRef:       step.StepRef,
		Status:        string(step.State),
		DurationMs:    elapsedMs(step.StartedAt, step.FinishedAt, event.CreatedAt),
		Attempt:       uint8(min(max(step.Attempt, 0), math.MaxUint8)), //nolint:gosec // clamped to uint8 range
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
