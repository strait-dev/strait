package events

import (
	"encoding/json"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// A cleanup run that ends and leaves a cleanup undone writes store.TopicCleanupFailed in the transaction that ends it,
// with its Record entry. The relay tells the subscriptions that ask for cleanup.failed and every notification channel
// of the project: the run whose cleanups they were keeps its own end, so nothing about that run says so.

// cleanupFailedPayload is the payload the end of the cleanup run writes.
type cleanupFailedPayload struct {
	RunID         string `json:"run_id"`
	ParentRunID   string `json:"parent_run_id"`
	WorkflowID    string `json:"workflow_id"`
	VersionID     string `json:"version_id"`
	State         string `json:"state"`
	FailureReason string `json:"failure_reason"`
}

// cleanupFailedMessage is what a subscription and a channel receive. It declares its fields in the order of their
// keys.
type cleanupFailedMessage struct {
	EventID       string    `json:"event_id,omitempty"`
	FailureReason string    `json:"failure_reason,omitempty"`
	ParentRunID   string    `json:"parent_run_id,omitempty"`
	ProjectID     string    `json:"project_id"`
	RunID         string    `json:"run_id"`
	Seq           int64     `json:"seq"`
	Status        string    `json:"status"`
	Timestamp     time.Time `json:"timestamp"`
	Type          string    `json:"type"`
	Version       int       `json:"version"`
	VersionID     string    `json:"version_id"`
	WorkflowID    string    `json:"workflow_id"`
}

// decodeCleanupFailed reads the failed cleanup run of a project. It reports false for any other event.
func decodeCleanupFailed(event store.OutboxEvent) (cleanupFailedPayload, bool) {
	if event.Topic != store.TopicCleanupFailed || event.ProjectID == nilUUID {
		return cleanupFailedPayload{}, false
	}
	var cleanup cleanupFailedPayload
	if err := json.Unmarshal(event.Payload, &cleanup); err != nil || cleanup.RunID == "" {
		return cleanupFailedPayload{}, false
	}
	return cleanup, true
}

// buildCleanupFailed gives the event one delivery for each subscription that asks for it and one for each channel of
// the project that hears of the run's environment.
func (r *Relay) buildCleanupFailed(e *batchEvent, due time.Time) error {
	if len(e.hooks) == 0 && len(e.channels) == 0 {
		return nil
	}
	c := e.cleanup
	payload, err := json.Marshal(cleanupFailedMessage{
		EventID: domain.PublicEventID(e.event.ID), FailureReason: c.FailureReason, ParentRunID: c.ParentRunID,
		ProjectID: e.event.ProjectID, RunID: c.RunID, Seq: e.event.Seq, Status: c.State,
		Timestamp: e.event.CreatedAt.UTC(), Type: domain.WebhookEventCleanupFailed, Version: e.event.Version,
		VersionID: c.VersionID, WorkflowID: c.WorkflowID,
	})
	if err != nil {
		return &sinkError{sink: sinkWebhook, err: fmt.Errorf("marshal cleanup failed payload: %w", err)}
	}
	r.tellWorkflowNews(e, domain.WebhookEventCleanupFailed, payload, due)
	return nil
}
