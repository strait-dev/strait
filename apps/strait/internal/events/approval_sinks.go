package events

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/store"
)

// approvalNewsPayload is the payload of an approval event.
type approvalNewsPayload struct {
	ApprovalID string     `json:"approval_id"`
	RunID      string     `json:"run_id"`
	ActionID   string     `json:"action_id"`
	StepRunID  string     `json:"step_run_id"`
	State      string     `json:"state"`
	ReasonCode string     `json:"reason_code"`
	ExpiresAt  *time.Time `json:"expires_at"`
}

// approvalWebhookPayload declares its fields in the order of their keys. It has
// ids and statuses only: what a person wrote, and what waits, are read with the API.
type approvalWebhookPayload struct {
	ActionID   string     `json:"action_id,omitempty"`
	ApprovalID string     `json:"approval_id"`
	EventID    string     `json:"event_id,omitempty"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
	ProjectID  string     `json:"project_id"`
	ReasonCode string     `json:"reason_code,omitempty"`
	RunID      string     `json:"run_id"`
	Seq        int64      `json:"seq"`
	Status     string     `json:"status"`
	StepRunID  string     `json:"step_run_id,omitempty"`
	Timestamp  time.Time  `json:"timestamp"`
	Type       string     `json:"type"`
	Version    int        `json:"version"`
}

// approvalNews is an approval event and the type a subscription asks for to get it.
type approvalNews struct {
	approvalNewsPayload

	eventType string
}

// decodeApprovalNews reads an approval event of a project. It reports false for any
// other event, and for a state no subscription can name.
func decodeApprovalNews(event store.OutboxEvent) (approvalNews, bool) {
	var news approvalNews
	switch event.Topic {
	case store.TopicApprovalCreated, store.TopicApprovalStateChanged, store.TopicApprovalEscalated:
	default:
		return news, false
	}
	if event.ProjectID == uuid.Nil.String() {
		return news, false
	}
	if err := json.Unmarshal(event.Payload, &news.approvalNewsPayload); err != nil || news.ApprovalID == "" {
		return news, false
	}
	news.eventType = approvalWebhookType(event.Topic, news.State)
	return news, news.eventType != ""
}

func approvalWebhookType(topic, state string) string {
	switch topic {
	case store.TopicApprovalCreated:
		return domain.WebhookEventApprovalRequested
	case store.TopicApprovalEscalated:
		return domain.WebhookEventApprovalEscalated
	}
	switch state {
	case "approved":
		return domain.WebhookEventApprovalApproved
	case "rejected":
		return domain.WebhookEventApprovalRejected
	case "expired":
		return domain.WebhookEventApprovalExpired
	case "canceled":
		return domain.WebhookEventApprovalCanceled
	default:
		return ""
	}
}

// typeHooks are the subscriptions that ask for an event type.
func typeHooks(targets []store.OutboxWebhookTarget, eventType string) []hookMatch {
	var matches []hookMatch
	for _, target := range targets {
		if domain.SubscribedTo(target.EventTypes, eventType) {
			matches = append(matches, hookMatch{target: target, eventType: eventType})
		}
	}
	return matches
}

// approvalWebhookRows builds one delivery per subscription that asks to hear of
// what happened to the approval.
func (r *Relay) approvalWebhookRows(e *batchEvent, due time.Time) ([]store.OutboxWebhookDelivery, error) {
	if len(e.hooks) == 0 {
		return nil, nil
	}
	a := e.approval
	payload, err := json.Marshal(approvalWebhookPayload{
		ActionID: a.ActionID, ApprovalID: a.ApprovalID, ExpiresAt: a.ExpiresAt, ProjectID: e.event.ProjectID, ReasonCode: a.ReasonCode,
		RunID: a.RunID, Status: a.State, StepRunID: a.StepRunID, Timestamp: e.event.CreatedAt.UTC(), Type: a.eventType,
		EventID: domain.PublicEventID(e.event.ID), Seq: e.event.Seq, Version: e.event.Version,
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

func (r *Relay) buildApproval(e *batchEvent, due time.Time) error {
	webhooks, err := r.approvalWebhookRows(e, due)
	if err != nil {
		return &sinkError{sink: sinkWebhook, err: err}
	}
	e.webhooks = webhooks
	return nil
}
