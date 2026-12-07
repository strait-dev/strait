package events

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"

	"github.com/google/uuid"
)

// Topics of the capture triggers. A cache topic is the prefix and the aggregate
// type.
const (
	topicRunCreated      = "run.created"
	topicRunStateChanged = "run.state_changed"
	topicRunDeleted      = "run.deleted"
	cacheTopicPrefix     = "cache."
)

// Sinks as named in errors and metrics.
const (
	sinkAudit        = "audit"
	sinkWebhook      = "webhook deliveries"
	sinkNotification = "notification deliveries"
	sinkRealtime     = "realtime"
	sinkCache        = "cache invalidation"
)

const (
	notificationMaxAttempts = 5
	runAuditSchema          = "run.audit.v1"
	runAuditActor           = "system:events"
	broadcastTimeout        = 2 * time.Second
	// jobDependencyListLimit is the page size inside the cached dependency list's
	// key.
	jobDependencyListLimit = 1000
)

// runPayload is the payload of a run event.
type runPayload struct {
	RunID         string     `json:"run_id"`
	JobID         string     `json:"job_id"`
	ProjectID     string     `json:"project_id"`
	State         string     `json:"state"`
	Attempt       int        `json:"attempt"`
	ExecutionMode string     `json:"execution_mode"`
	CreatedAt     *time.Time `json:"created_at,omitempty"`
	ScheduledAt   *time.Time `json:"scheduled_at,omitempty"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	FinishedAt    *time.Time `json:"finished_at,omitempty"`
}

// runState reads a stored run status.
func runState(status string) (domain.RunStateName, bool) {
	state, err := domain.ParseRunState(status)
	return state, err == nil
}

// decodeRun reads a run event. It reports false for an event that is not about a
// run or whose payload cannot be read.
func decodeRun(event store.OutboxEvent) (runPayload, bool) {
	var run runPayload
	switch event.Topic {
	case topicRunCreated, topicRunStateChanged, topicRunDeleted:
	default:
		return run, false
	}
	if err := json.Unmarshal(event.Payload, &run); err != nil || run.RunID == "" {
		return run, false
	}
	return run, true
}

// finished reports whether the event is a run reaching a final state.
func finished(event store.OutboxEvent, run runPayload) bool {
	state, ok := runState(run.State)
	return ok && state.IsFinal() && event.Topic != topicRunDeleted
}

// fanout holds what one pass has read for its sinks.
type fanout struct {
	relay         *Relay
	details       map[string]store.OutboxRunDetail
	subscriptions map[string][]domain.WebhookSubscription
	channels      map[string][]domain.NotificationChannel
}

// newFanout reads, in one query, the parts of the batch's runs that their events
// do not carry.
func (r *Relay) newFanout(ctx context.Context, tx Store, batch []store.OutboxEvent) (*fanout, error) {
	var runIDs []string
	for _, event := range batch {
		if run, ok := decodeRun(event); ok && event.Topic != topicRunDeleted {
			runIDs = append(runIDs, run.RunID)
		}
	}
	slices.Sort(runIDs)
	details, err := tx.ListOutboxRunDetails(ctx, relayScope, slices.Compact(runIDs))
	if err != nil {
		return nil, fmt.Errorf("load run details: %w", err)
	}
	return &fanout{
		relay:         r,
		details:       details,
		subscriptions: map[string][]domain.WebhookSubscription{},
		channels:      map[string][]domain.NotificationChannel{},
	}, nil
}

// runDetail returns what was read about the run, when the run is in the event's
// project. The run id comes out of the payload, so it is not trusted to be.
func runDetail(details map[string]store.OutboxRunDetail, projectID, runID string) store.OutboxRunDetail {
	if detail := details[runID]; detail.ProjectID == projectID {
		return detail
	}
	return store.OutboxRunDetail{}
}

// writes reports whether the event may call for rows.
func (f *fanout) writes(event store.OutboxEvent) bool {
	_, ok := decodeRun(event)
	return ok && event.ProjectID != uuid.Nil.String()
}

// write creates the webhook and notification deliveries of a run event and
// returns its audit entry, if it has one. The project is the event's, never one
// read from its payload.
func (f *fanout) write(ctx context.Context, tx Store, event store.OutboxEvent) (*domain.AuditEvent, error) {
	run, ok := decodeRun(event)
	if !ok {
		return nil, nil
	}
	run.ProjectID = event.ProjectID
	entry, err := auditEntry(event, run)
	if err != nil {
		return nil, &sinkError{sink: sinkAudit, err: err}
	}
	if event.Topic == topicRunDeleted {
		return entry, nil
	}
	if err := f.webhooks(ctx, tx, event, run); err != nil {
		return nil, &sinkError{sink: sinkWebhook, err: err}
	}
	if err := f.notifications(ctx, tx, event, run); err != nil {
		return nil, &sinkError{sink: sinkNotification, err: err}
	}
	return entry, nil
}

// auditEntry records a run's creation, final state and deletion, and is nil for
// any other event. The entry's id is the event's, and it commits with the event's
// publication mark, so an event leaves exactly one entry.
func auditEntry(event store.OutboxEvent, run runPayload) (*domain.AuditEvent, error) {
	var action, change string
	switch {
	case event.Topic == topicRunCreated:
		action, change = "run.created", "created"
	case event.Topic == topicRunDeleted:
		action, change = "run.deleted", "deleted"
	case finished(event, run):
		action, change = "run."+run.State, "state_changed"
	default:
		return nil, nil
	}
	details, err := json.Marshal(map[string]any{
		"schema_version": runAuditSchema,
		"event_id":       event.ID,
		"run_id":         run.RunID,
		"job_id":         run.JobID,
		"project_id":     run.ProjectID,
		"status":         run.State,
		"attempt":        run.Attempt,
		"change":         change,
		"changed_at":     event.CreatedAt.UTC(),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal audit details: %w", err)
	}
	return &domain.AuditEvent{
		ID:           event.ID,
		ProjectID:    run.ProjectID,
		ActorID:      runAuditActor,
		ActorType:    "system",
		Action:       action,
		ResourceType: "run",
		ResourceID:   run.RunID,
		Details:      details,
	}, nil
}

// webhooks queues one delivery per active subscription that asks for the run's
// new state.
func (f *fanout) webhooks(ctx context.Context, tx Store, event store.OutboxEvent, run runPayload) error {
	state, ok := runState(run.State)
	if !ok {
		return nil
	}
	subscriptions, ok := f.subscriptions[run.ProjectID]
	if !ok {
		var err error
		subscriptions, err = tx.ListWebhookSubscriptions(ctx, run.ProjectID)
		if err != nil {
			return err
		}
		f.subscriptions[run.ProjectID] = subscriptions
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return fmt.Errorf("scope run webhooks: %w", err)
	}
	for _, sub := range subscriptions {
		if !sub.Active || sub.ProjectID != run.ProjectID {
			continue
		}
		eventType := subscribedType(sub.EventTypes, state)
		if eventType == "" {
			continue
		}
		written, err := tx.RunWebhookDeliveryExists(ctx, scope, run.RunID, sub.ID, eventType, event.CreatedAt)
		if err != nil {
			return err
		}
		if written {
			continue
		}
		detail := runDetail(f.details, run.ProjectID, run.RunID)
		payload, err := json.Marshal(map[string]any{
			"type":       eventType,
			"run_id":     run.RunID,
			"job_id":     run.JobID,
			"project_id": run.ProjectID,
			"status":     run.State,
			"attempt":    run.Attempt,
			"result":     detail.Result,
			"error":      detail.Error,
			"timestamp":  event.CreatedAt.UTC(),
		})
		if err != nil {
			return fmt.Errorf("marshal webhook payload: %w", err)
		}
		due := time.Now()
		if err := tx.CreateWebhookDelivery(ctx, &domain.WebhookDelivery{
			SubscriptionID: sub.ID,
			RunID:          run.RunID,
			JobID:          run.JobID,
			ProjectID:      run.ProjectID,
			WebhookURL:     sub.WebhookURL,
			RetryPolicy:    domain.WebhookRetryPolicyExponential,
			Status:         domain.WebhookStatusPending,
			MaxAttempts:    f.relay.cfg.WebhookMaxAttempts,
			NextRetryAt:    &due,
			Payload:        payload,
			DedupeKey:      deliveryKey(event.ID, sub.ID),
		}); err != nil {
			return err
		}
	}
	return nil
}

// subscribedType returns the event type a subscription gets a run's new state as,
// or "" when it did not ask for it. A subscription gets one delivery per state
// change: a dead lettered run is a failed one to a subscription that names
// run.failed, and an expired run a canceled one to a subscription that names
// run.canceled, which is how the executor sends them.
func subscribedType(types []string, state domain.RunStateName) string {
	asks := func(eventType string) bool {
		return slices.Contains(types, eventType) || slices.Contains(types, "*")
	}
	switch {
	case state == domain.RunStateDeadLetter && asks(domain.WebhookEventRunFailed):
		return domain.WebhookEventRunFailed
	case state == domain.RunStateExpired && asks(domain.WebhookEventRunCanceled):
		return domain.WebhookEventRunCanceled
	case asks(domain.RunEventType(state)):
		return domain.RunEventType(state)
	default:
		return ""
	}
}

func deliveryKey(eventID, targetID string) string {
	return "event:" + eventID + ":" + targetID
}

// notificationType maps a final state to the event type notification channels
// receive.
func notificationType(state domain.RunStateName) string {
	switch state {
	case domain.RunStateExpired, domain.RunStateDeadLetter:
		return domain.RunEventType(domain.RunStateFailed)
	default:
		return domain.RunEventType(state)
	}
}

// notifications queues one delivery per enabled channel when a run finishes.
func (f *fanout) notifications(ctx context.Context, tx Store, event store.OutboxEvent, run runPayload) error {
	if !finished(event, run) {
		return nil
	}
	state, _ := runState(run.State)
	channels, ok := f.channels[run.ProjectID]
	if !ok {
		var err error
		channels, err = tx.ListEnabledNotificationChannels(ctx, run.ProjectID)
		if err != nil {
			return err
		}
		f.channels[run.ProjectID] = channels
	}
	if len(channels) == 0 {
		return nil
	}
	eventType := notificationType(state)
	payload, err := json.Marshal(map[string]any{
		"event_type": eventType,
		"run_id":     run.RunID,
		"job_id":     run.JobID,
		"project_id": run.ProjectID,
		"status":     run.State,
		"attempt":    run.Attempt,
		"error":      runDetail(f.details, run.ProjectID, run.RunID).Error,
		"timestamp":  event.CreatedAt.UTC(),
	})
	if err != nil {
		return fmt.Errorf("marshal notification payload: %w", err)
	}
	for _, channel := range channels {
		if channel.ProjectID != run.ProjectID {
			continue
		}
		due := time.Now()
		if err := tx.CreateNotificationDelivery(ctx, &domain.NotificationDelivery{
			ChannelID:   channel.ID,
			ProjectID:   run.ProjectID,
			EventType:   eventType,
			Payload:     payload,
			Status:      "pending",
			MaxAttempts: notificationMaxAttempts,
			NextRetryAt: &due,
			DedupeKey:   deliveryKey(event.ID, channel.ID),
		}); err != nil {
			return err
		}
	}
	return nil
}

// realtimeEnvelope is what a live subscriber receives. A client drops repeats by
// id, and ignores a seq lower than one it has seen for the same table and
// aggregate_id: a replaced relay can send an old batch after its successor.
type realtimeEnvelope struct {
	ID          string          `json:"id"`
	Seq         int64           `json:"seq"`
	Topic       string          `json:"topic"`
	Table       string          `json:"table"`
	AggregateID string          `json:"aggregate_id"`
	Action      string          `json:"action"`
	Record      json.RawMessage `json:"record"`
	Timestamp   time.Time       `json:"timestamp"`
}

// realtimeMessage returns the live update for an event, if it has one.
func realtimeMessage(event store.OutboxEvent) (pubsub.PubSubMessage, bool) {
	var feed string
	switch event.AggregateType {
	case "run":
		feed = domain.RealtimeRuns
	case "workflow_run":
		feed = domain.RealtimeWorkflowRuns
	case "event_trigger":
		feed = domain.RealtimeEventTriggers
	default:
		return pubsub.PubSubMessage{}, false
	}
	if event.ProjectID == uuid.Nil.String() {
		return pubsub.PubSubMessage{}, false
	}
	action := "update"
	switch {
	case strings.HasSuffix(event.Topic, ".created"):
		action = "insert"
	case strings.HasSuffix(event.Topic, ".deleted"):
		action = "delete"
	}
	data, err := json.Marshal(realtimeEnvelope{
		ID:          event.ID,
		Seq:         event.Seq,
		Topic:       event.Topic,
		Table:       feed,
		AggregateID: event.AggregateID,
		Action:      action,
		Record:      event.Payload,
		Timestamp:   event.CreatedAt.UTC(),
	})
	if err != nil {
		return pubsub.PubSubMessage{}, false
	}
	return pubsub.PubSubMessage{Channel: domain.RealtimeChannel(event.ProjectID, feed), Data: data}, true
}

// cachePayload is the payload of a cache event.
type cachePayload struct {
	ID        string `json:"id"`
	ProjectID string `json:"project_id"`
	UserID    string `json:"user_id"`
	JobID     string `json:"job_id"`
	KeyHash   string `json:"key_hash"`
	Version   int64  `json:"version"`
}

// cacheKeys maps a cache aggregate to the cached value it makes stale. The
// namespaces are the ones the strong cache policies declare.
var cacheKeys = map[string]struct {
	namespace string
	key       func(cachePayload) string
}{
	"api_key":      {"authn_keys", func(p cachePayload) string { return p.KeyHash }},
	"project_role": {"permission_project", func(p cachePayload) string { return p.ProjectID }},
	"member_permission": {"permission", func(p cachePayload) string {
		if p.ProjectID == "" || p.UserID == "" {
			return ""
		}
		return p.ProjectID + "\x00" + p.UserID
	}},
	"project_quota": {"quota", func(p cachePayload) string { return p.ProjectID }},
	"job":           {"worker_job", func(p cachePayload) string { return p.ID }},
	"job_dependency": {"api_job_dependencies", func(p cachePayload) string {
		if p.JobID == "" {
			return ""
		}
		return p.JobID + "\x00" + strconv.Itoa(jobDependencyListLimit) + "\x00"
	}},
}

// InvalidatedNamespaces returns the cache namespaces that cache events
// invalidate, keyed by topic.
func InvalidatedNamespaces() map[string]string {
	out := make(map[string]string, len(cacheKeys))
	for aggregate, target := range cacheKeys {
		out[cacheTopicPrefix+aggregate] = target.namespace
	}
	return out
}

// invalidation returns the cache entry an event makes stale. An event whose row
// has no addressable key has none.
func invalidation(event store.OutboxEvent) (namespace, key string, version int64, ok bool) {
	aggregate, isCache := strings.CutPrefix(event.Topic, cacheTopicPrefix)
	target, known := cacheKeys[aggregate]
	if !isCache || !known {
		return "", "", 0, false
	}
	var payload cachePayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return "", "", 0, false
	}
	key = target.key(payload)
	if key == "" {
		return "", "", 0, false
	}
	version = payload.Version
	if version <= 0 {
		version = event.CreatedAt.UnixNano()
	}
	return target.namespace, key, version, true
}

// broadcast publishes live updates and cache invalidations in event order. Both
// are best effort: a client reads current state when it reconnects and every
// cached value expires, so a Redis outage must not hold back delivery rows.
func (r *Relay) broadcast(ctx context.Context, delivered []store.OutboxEvent) {
	ctx, cancel := context.WithTimeout(ctx, broadcastTimeout)
	defer cancel()

	var messages []pubsub.PubSubMessage
	for _, event := range delivered {
		if message, ok := realtimeMessage(event); ok {
			messages = append(messages, message)
		}
		if r.cfg.Cache == nil {
			continue
		}
		if namespace, key, version, ok := invalidation(event); ok {
			if err := r.cfg.Cache.PublishInvalidate(ctx, namespace, key, version); err != nil {
				recordSinkError(ctx, sinkCache)
				r.cfg.Logger.Warn("publish cache invalidation", "event_id", event.ID, "namespace", namespace, "error", err)
			}
		}
	}
	if r.cfg.Realtime == nil || len(messages) == 0 {
		return
	}
	if err := r.cfg.Realtime.PublishBatch(ctx, messages); err != nil {
		recordSinkError(ctx, sinkRealtime)
		r.cfg.Logger.Warn("publish realtime events", "count", len(messages), "error", err)
	}
}

// wakeSLOs asks for an early evaluation of the jobs whose runs finished.
func (r *Relay) wakeSLOs(delivered []store.OutboxEvent) {
	if r.cfg.SLO == nil {
		return
	}
	woken := map[string]bool{}
	for _, event := range delivered {
		run, ok := decodeRun(event)
		if !ok || run.JobID == "" || woken[run.JobID] || !finished(event, run) {
			continue
		}
		woken[run.JobID] = true
		r.cfg.SLO.Wake(run.JobID)
	}
}
