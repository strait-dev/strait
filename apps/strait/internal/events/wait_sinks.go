package events

import (
	"encoding/json"
	"fmt"
	"math"
	"time"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/store"
)

// An event wait and an approval are announced by the capture triggers in the
// transaction that writes them, so what follows from each is built here and not
// by whoever wrote it.

const (
	topicEventWaitCreated = "event_trigger.created"
	topicEventWaitChanged = "event_trigger.state_changed"

	// waitNotifyMaxAttempts is the attempt limit of a wait's notification. It is
	// not the limit of subscription deliveries, which is configured.
	waitNotifyMaxAttempts = 5
)

// approvalPayload is what the analytics keep of the event of a pipeline step's approval.
type approvalPayload struct {
	ApprovalID  string     `json:"approval_id"`
	RunID       string     `json:"run_id"`
	StepRunID   string     `json:"step_run_id"`
	State       string     `json:"state"`
	RequestedAt time.Time  `json:"requested_at"`
	DecidedAt   *time.Time `json:"decided_at"`
}

// closedWaitPayload is what the relay reads from the event of a wait that was
// answered or ran out of time.
type closedWaitPayload struct {
	TriggerID  string     `json:"event_trigger_id"`
	State      string     `json:"state"`
	ReceivedAt *time.Time `json:"received_at"`
}

// waitNotifyPayload tells the receiver of a wait's notify URL where to send the
// event the wait is for.
type waitNotifyPayload struct {
	EventKey    string    `json:"event_key"`
	TriggerID   string    `json:"trigger_id"`
	ProjectID   string    `json:"project_id"`
	ExpiresAt   time.Time `json:"expires_at"`
	CallbackURL string    `json:"callback_url"`
	EventID     string    `json:"event_id,omitempty"`
	Seq         int64     `json:"seq"`
	Version     int       `json:"version"`
}

// decodeNewWait returns the id of the event wait a project's event says was
// created.
func decodeNewWait(event store.OutboxEvent) (string, bool) {
	if event.Topic != topicEventWaitCreated || event.ProjectID == nilUUID {
		return "", false
	}
	return event.AggregateID, event.AggregateID != ""
}

// decodeClosedWait reads a project's wait being answered or running out of time.
func decodeClosedWait(event store.OutboxEvent) (closedWaitPayload, bool) {
	if event.Topic != topicEventWaitChanged || event.ProjectID == nilUUID {
		return closedWaitPayload{}, false
	}
	var closed closedWaitPayload
	if err := json.Unmarshal(event.Payload, &closed); err != nil || closed.TriggerID == "" {
		return closedWaitPayload{}, false
	}
	return closed, closed.State == domain.EventTriggerStatusReceived || closed.State == domain.EventTriggerStatusTimedOut
}

// decodeApproval reads the approval of a pipeline step being requested or ended, in a project.
func decodeApproval(event store.OutboxEvent) (approvalPayload, bool) {
	switch event.Topic {
	case store.TopicApprovalCreated, store.TopicApprovalStateChanged:
	default:
		return approvalPayload{}, false
	}
	if event.ProjectID == nilUUID {
		return approvalPayload{}, false
	}
	var approval approvalPayload
	if err := json.Unmarshal(event.Payload, &approval); err != nil || approval.ApprovalID == "" || approval.StepRunID == "" {
		return approvalPayload{}, false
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
		EventID:     domain.PublicEventID(e.event.ID),
		Seq:         e.event.Seq,
		Version:     e.event.Version,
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
			EventID:        e.event.ID,
		},
		ChangedAt: e.event.CreatedAt,
	}}
	return nil
}

func waitRecord(environmentID, triggerID string, wait store.OutboxEventWait) clickhouse.EventTriggerEventRecord {
	return clickhouse.EventTriggerEventRecord{
		TriggerID:     triggerID,
		EventKey:      wait.EventKey,
		ProjectID:     wait.ProjectID,
		EnvironmentID: environmentID,
		SourceType:    wait.SourceType,
		Status:        domain.EventTriggerStatusWaiting,
		TimeoutSecs:   uint32(min(max(wait.TimeoutSecs, 0), math.MaxInt32)),
		CreatedAt:     wait.RequestedAt,
	}
}

// closedWaitRecord is the row of a wait that was answered or ran out of time. A
// sleep also ends as received, but no event arrived for it and its length is not
// a latency, so it has no row.
func closedWaitRecord(event store.OutboxEvent, closed closedWaitPayload, wait store.OutboxEventWait) (clickhouse.EventTriggerEventRecord, bool) {
	received := closed.State == domain.EventTriggerStatusReceived
	if received && wait.TriggerType == domain.TriggerTypeSleep {
		return clickhouse.EventTriggerEventRecord{}, false
	}
	record := waitRecord(event.EnvironmentID, closed.TriggerID, wait)
	record.Status = closed.State
	// A timeout stamps no time on the wait: it ended when the change was made.
	ended := event.CreatedAt
	if received && closed.ReceivedAt != nil {
		record.ReceivedAt, ended = closed.ReceivedAt, *closed.ReceivedAt
	}
	record.WaitDurationMs = uint64(max(ended.Sub(wait.RequestedAt).Milliseconds(), 0))
	return record, true
}

func approvalRecord(event store.OutboxEvent, approval approvalPayload) clickhouse.PipelineApprovalEventRecord {
	return clickhouse.PipelineApprovalEventRecord{
		ApprovalID:    approval.ApprovalID,
		PipelineRunID: approval.RunID,
		StepRunID:     approval.StepRunID,
		ProjectID:     event.ProjectID,
		EnvironmentID: event.EnvironmentID,
		Status:        approval.State,
		RequestedAt:   approval.RequestedAt,
		ApprovedAt:    approval.DecidedAt,
	}
}
