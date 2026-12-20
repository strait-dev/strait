package events

import (
	"encoding/json"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// A workflow run the hold policy paused writes store.TopicWorkflowRunVersionHeld in the transaction of the pause,
// once for each hold. The relay tells the subscriptions that ask for run.version_held and every
// notification channel of the run's project: nothing moves the run until its code version is registered again or a
// person resumes or cancels it.

// versionHeldPayload is the payload the pause writes.
type versionHeldPayload struct {
	RunID       string `json:"run_id"`
	WorkflowID  string `json:"workflow_id"`
	VersionID   string `json:"version_id"`
	CodeVersion string `json:"code_version"`
}

// versionHeldMessage is what a subscription and a channel receive. It declares its fields in the order of their
// keys.
type versionHeldMessage struct {
	CodeVersion string              `json:"code_version"`
	EventID     string              `json:"event_id,omitempty"`
	Kind        domain.RunKind      `json:"kind"`
	ParentRunID string              `json:"parent_run_id,omitempty"`
	ProjectID   string              `json:"project_id"`
	RunID       string              `json:"run_id"`
	Seq         int64               `json:"seq"`
	Status      domain.RunStateName `json:"status"`
	Target      runTarget           `json:"target"`
	Timestamp   time.Time           `json:"timestamp"`
	Type        string              `json:"type"`
	Version     int                 `json:"version"`
	VersionID   string              `json:"version_id"`
	WorkflowID  string              `json:"workflow_id"`
}

// decodeVersionHeld reads the hold of a workflow run of a project. It reports false for any other event.
func decodeVersionHeld(event store.OutboxEvent) (versionHeldPayload, bool) {
	if event.Topic != store.TopicWorkflowRunVersionHeld || event.ProjectID == nilUUID {
		return versionHeldPayload{}, false
	}
	var held versionHeldPayload
	if err := json.Unmarshal(event.Payload, &held); err != nil || held.RunID == "" {
		return versionHeldPayload{}, false
	}
	return held, true
}

// buildVersionHeld gives the event one delivery for each subscription that asks for it and one for each channel of
// the project that hears of the run's environment.
func (r *Relay) buildVersionHeld(e *batchEvent, due time.Time) error {
	if len(e.hooks) == 0 && len(e.channels) == 0 {
		return nil
	}
	h := e.held
	payload, err := json.Marshal(versionHeldMessage{
		CodeVersion: h.CodeVersion, Kind: domain.RunKindWorkflow, ParentRunID: e.facts.ParentRunID, ProjectID: e.event.ProjectID, RunID: h.RunID,
		Status: domain.RunStatePaused, Target: runTarget{ID: h.WorkflowID, Kind: domain.RunKindWorkflow, VersionID: h.VersionID},
		Timestamp: e.event.CreatedAt.UTC(),
		Type:      domain.WebhookEventWorkflowRunVersionHeld, VersionID: h.VersionID, WorkflowID: h.WorkflowID,
		EventID: domain.PublicEventID(e.event.ID), Seq: e.event.Seq, Version: e.event.Version,
	})
	if err != nil {
		return &sinkError{sink: sinkWebhook, err: fmt.Errorf("marshal version held payload: %w", err)}
	}
	r.tellWorkflowNews(e, domain.WebhookEventWorkflowRunVersionHeld, payload, due)
	return nil
}

// tellWorkflowNews gives the event one delivery of payload for each of its subscriptions and each of its channels
// that hears of the run's environment.
func (r *Relay) tellWorkflowNews(e *batchEvent, eventType string, payload []byte, due time.Time) {
	webhooks := make([]store.OutboxWebhookDelivery, 0, len(e.hooks))
	for _, hook := range e.hooks {
		webhooks = append(webhooks, store.OutboxWebhookDelivery{
			Delivery:  r.webhookDelivery(e.event, hook.target, payload, due),
			EventType: hook.eventType,
			ChangedAt: e.event.CreatedAt,
		})
	}
	e.webhooks = webhooks
	e.notifications = channelDeliveries(e, e.event.EnvironmentID, eventType, payload, due)
}
