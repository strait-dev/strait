package events

import (
	"encoding/json"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// The Insights module finds things out on a timer and writes each as an event. An objective whose error budget runs
// low is told to the subscriptions that ask for slo.budget_warning. A job whose duration or failure rate left its
// usual range is told to the notification channels that hear of the job's environment.

// insightNews is what an event of the Insights module says. One of the two is set.
type insightNews struct {
	budget  *store.SLOBudgetWarning
	anomaly *store.JobAnomaly
}

// budgetWarningMessage is what a subscription receives. Event repeats Type under the key this message had before it
// had the fields every message has. It declares its fields in the order of their keys.
type budgetWarningMessage struct {
	BudgetRemaining float64   `json:"budget_remaining"`
	CurrentValue    float64   `json:"current_value"`
	Event           string    `json:"event"`
	EventID         string    `json:"event_id,omitempty"`
	JobID           string    `json:"job_id"`
	Metric          string    `json:"metric"`
	ProjectID       string    `json:"project_id"`
	Seq             int64     `json:"seq"`
	SLOID           string    `json:"slo_id"`
	Target          float64   `json:"target"`
	Timestamp       time.Time `json:"timestamp"`
	Type            string    `json:"type"`
	Version         int       `json:"version"`
}

// jobAnomalyMessage is what a channel receives. It declares its fields in the order of their keys.
type jobAnomalyMessage struct {
	Average        float64   `json:"average"`
	EndpointHealth *float64  `json:"endpoint_health_score"`
	EventID        string    `json:"event_id,omitempty"`
	JobID          string    `json:"job_id"`
	Limit          float64   `json:"limit"`
	Metric         string    `json:"metric"`
	ProjectID      string    `json:"project_id"`
	Runs           int64     `json:"runs"`
	Seq            int64     `json:"seq"`
	Timestamp      time.Time `json:"timestamp"`
	Type           string    `json:"type"`
	Value          float64   `json:"value"`
	Version        int       `json:"version"`
}

// decodeInsight reads an event of the Insights module about a project. It reports false for any other event.
func decodeInsight(event store.OutboxEvent) (insightNews, bool) {
	if event.ProjectID == nilUUID {
		return insightNews{}, false
	}
	switch event.Topic {
	case store.TopicSLOBudgetWarning:
		var warning store.SLOBudgetWarning
		if err := json.Unmarshal(event.Payload, &warning); err != nil || warning.SLOID == "" {
			return insightNews{}, false
		}
		return insightNews{budget: &warning}, true
	case store.TopicJobAnomaly:
		var anomaly store.JobAnomaly
		if err := json.Unmarshal(event.Payload, &anomaly); err != nil || anomaly.JobID == "" {
			return insightNews{}, false
		}
		return insightNews{anomaly: &anomaly}, true
	default:
		return insightNews{}, false
	}
}

// matchInsight gives the event the targets of its project that are told of it.
func (e *batchEvent) matchInsight(hooks []store.OutboxWebhookTarget, channels []store.OutboxChannelTarget) {
	if e.insight.budget != nil {
		e.hooks = approvalHooks(hooks, domain.WebhookEventSLOBudgetWarning)
		return
	}
	e.channels = channels
}

// buildInsight gives the event one delivery for each of its targets.
func (r *Relay) buildInsight(e *batchEvent, due time.Time) error {
	if a := e.insight.anomaly; a != nil && len(e.channels) > 0 {
		payload, err := json.Marshal(jobAnomalyMessage{
			Average: a.Average, EndpointHealth: a.EndpointHealth, JobID: a.JobID, Limit: a.Limit, Metric: a.Metric,
			ProjectID: e.event.ProjectID, Runs: a.Runs, Timestamp: e.event.CreatedAt.UTC(),
			Type: domain.NotificationEventJobAnomaly, Value: a.Value,
			EventID: domain.PublicEventID(e.event.ID), Seq: e.event.Seq, Version: e.event.Version,
		})
		if err != nil {
			return &sinkError{sink: sinkNotification, err: fmt.Errorf("marshal job anomaly payload: %w", err)}
		}
		e.notifications = channelDeliveries(e, e.event.EnvironmentID, domain.NotificationEventJobAnomaly, payload, due)
	}
	if b := e.insight.budget; b != nil && len(e.hooks) > 0 {
		payload, err := json.Marshal(budgetWarningMessage{
			BudgetRemaining: b.BudgetRemaining, CurrentValue: b.CurrentValue, Event: domain.WebhookEventSLOBudgetWarning,
			JobID: b.JobID, Metric: b.Metric, ProjectID: e.event.ProjectID, SLOID: b.SLOID, Target: b.Target,
			Timestamp: e.event.CreatedAt.UTC(), Type: domain.WebhookEventSLOBudgetWarning,
			EventID: domain.PublicEventID(e.event.ID), Seq: e.event.Seq, Version: e.event.Version,
		})
		if err != nil {
			return &sinkError{sink: sinkWebhook, err: fmt.Errorf("marshal budget warning payload: %w", err)}
		}
		e.webhooks = make([]store.OutboxWebhookDelivery, 0, len(e.hooks))
		for _, hook := range e.hooks {
			e.webhooks = append(e.webhooks, store.OutboxWebhookDelivery{
				Delivery:  r.webhookDelivery(e.event, hook.target, payload, due),
				EventType: hook.eventType,
				ChangedAt: e.event.CreatedAt,
			})
		}
	}
	return nil
}
