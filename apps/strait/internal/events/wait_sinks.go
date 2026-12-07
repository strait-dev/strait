package events

import (
	"encoding/json"
	"fmt"
	"math"
	"time"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/store"

	"github.com/google/uuid"
)

// An event wait and an approval are announced by the capture triggers in the
// transaction that writes them, so what follows from each is built here and not
// by whoever wrote it.

const (
	topicEventWaitCreated     = "event_trigger.created"
	topicApprovalCreated      = "workflow_step_approval.created"
	topicApprovalStateChanged = "workflow_step_approval.state_changed"

	// waitNotifyMaxAttempts is the attempt limit of a wait's notification. It is
	// not the limit of subscription deliveries, which is configured.
	waitNotifyMaxAttempts = 5
)

// approvalPayload is the payload of an approval event.
type approvalPayload struct {
	ApprovalID    string     `json:"approval_id"`
	WorkflowRunID string     `json:"workflow_run_id"`
	StepRunID     string     `json:"step_run_id"`
	State         string     `json:"state"`
	RequestedAt   time.Time  `json:"requested_at"`
	ApprovedAt    *time.Time `json:"approved_at"`
}

// waitNotifyPayload tells the receiver of a wait's notify URL where to send the
// event the wait is for.
type waitNotifyPayload struct {
	EventKey    string    `json:"event_key"`
	TriggerID   string    `json:"trigger_id"`
	ProjectID   string    `json:"project_id"`
	ExpiresAt   time.Time `json:"expires_at"`
	CallbackURL string    `json:"callback_url"`
}

// decodeNewWait returns the id of the event wait a project's event says was
// created.
func decodeNewWait(event store.OutboxEvent) (string, bool) {
	if event.Topic != topicEventWaitCreated || event.ProjectID == uuid.Nil.String() {
		return "", false
	}
	return event.AggregateID, event.AggregateID != ""
}

// decodeApproval reads an approval being requested or decided, in a project.
func decodeApproval(event store.OutboxEvent) (approvalPayload, bool) {
	var approval approvalPayload
	switch event.Topic {
	case topicApprovalCreated, topicApprovalStateChanged:
	default:
		return approval, false
	}
	if event.ProjectID == uuid.Nil.String() {
		return approval, false
	}
	if err := json.Unmarshal(event.Payload, &approval); err != nil || approval.ApprovalID == "" {
		return approval, false
	}
	return approval, true
}

// buildWait builds the notification of a new wait that has a notify URL. A wait
// that is gone, or is not of the event's project, has nobody to tell.
func (r *Relay) buildWait(e *batchEvent, wait store.OutboxEventWait, due time.Time) error {
	if wait.ProjectID != e.event.ProjectID || wait.NotifyURL == "" {
		return nil
	}
	payload, err := json.Marshal(waitNotifyPayload{
		EventKey:    wait.EventKey,
		TriggerID:   e.waitID,
		ProjectID:   e.event.ProjectID,
		ExpiresAt:   wait.ExpiresAt.UTC(),
		CallbackURL: "/v1/events/" + wait.EventKey + "/send",
	})
	if err != nil {
		return &sinkError{sink: sinkWebhook, err: fmt.Errorf("marshal wait notification: %w", err)}
	}
	e.webhooks = []store.OutboxWebhookDelivery{{
		Delivery: domain.WebhookDelivery{
			EventTriggerID: e.waitID,
			ProjectID:      e.event.ProjectID,
			WebhookURL:     wait.NotifyURL,
			RetryPolicy:    domain.WebhookRetryPolicyExponential,
			Status:         domain.WebhookStatusPending,
			MaxAttempts:    waitNotifyMaxAttempts,
			NextRetryAt:    &due,
			Payload:        payload,
			DedupeKey:      deliveryKey(e.event.ID, e.waitID),
		},
		ChangedAt: e.event.CreatedAt,
	}}
	return nil
}

func waitRecord(triggerID string, wait store.OutboxEventWait) clickhouse.EventTriggerEventRecord {
	return clickhouse.EventTriggerEventRecord{
		TriggerID:   triggerID,
		EventKey:    wait.EventKey,
		ProjectID:   wait.ProjectID,
		SourceType:  wait.SourceType,
		Status:      domain.EventTriggerStatusWaiting,
		TimeoutSecs: uint32(min(max(wait.TimeoutSecs, 0), math.MaxInt32)), //nolint:gosec // clamped to uint32 range
		CreatedAt:   wait.RequestedAt,
	}
}

func approvalRecord(event store.OutboxEvent, approval approvalPayload) clickhouse.WorkflowApprovalEventRecord {
	return clickhouse.WorkflowApprovalEventRecord{
		ApprovalID:    approval.ApprovalID,
		WorkflowRunID: approval.WorkflowRunID,
		StepRunID:     approval.StepRunID,
		ProjectID:     event.ProjectID,
		Status:        approval.State,
		RequestedAt:   approval.RequestedAt,
		ApprovedAt:    approval.ApprovedAt,
	}
}
