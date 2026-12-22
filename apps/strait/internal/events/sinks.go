package events

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/pubsub"
	"strait/internal/store"
)

// nilUUID is the canonical text of the zero UUID. Comparing against it avoids
// formatting uuid.Nil on every event.
const nilUUID = "00000000-0000-0000-0000-000000000000"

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
	sinkLogDrain     = "log drain feed"
	sinkRealtime     = "realtime"
	sinkCache        = "cache invalidation"
	sinkBarrier      = "cache barrier"
	sinkJobStats     = "job stats"
	// sinkVersion is the failure of an event whose payload shape this relay does not know.
	sinkVersion = "event version"
)

const (
	notificationMaxAttempts = 5
	runAuditSchema          = "run.audit.v1"
	runAuditActor           = store.RecordRelayActor
	broadcastTimeout        = 2 * time.Second
	// barrierTimeout bounds one barrier write. A pass holds its transaction open
	// meanwhile, so it is short, and one failure ends the pass's writes.
	barrierTimeout = 2 * time.Second
	// barrierMaxBackoff caps the wait before a barrier is written again: a stale
	// permission is served until it is, so the wait stays short.
	barrierMaxBackoff = 15 * time.Second
	// jobDependencyListLimit is the page size inside the cached dependency list's
	// key.
	jobDependencyListLimit = 1000
)

// runPayload is the payload of a run event.
type runPayload struct {
	RunID string `json:"run_id"`
	// JobID is the definition of the run, which is a job's id only for a run of a job. Kind says what it is, and is
	// empty in an event whose writer does not.
	JobID         string         `json:"job_id"`
	Kind          domain.RunKind `json:"kind,omitempty"`
	ProjectID     string         `json:"project_id"`
	State         string         `json:"state"`
	FromState     string         `json:"from_state,omitempty"`
	Attempt       int            `json:"attempt"`
	ExecutionMode string         `json:"execution_mode"`
	CreatedAt     *time.Time     `json:"created_at,omitempty"`
	ScheduledAt   *time.Time     `json:"scheduled_at,omitempty"`
	StartedAt     *time.Time     `json:"started_at,omitempty"`
	FinishedAt    *time.Time     `json:"finished_at,omitempty"`
	FailureReason string         `json:"failure_reason,omitempty"`
	// Asked is who asked for the run (Asked), on a created event only.
	Asked json.RawMessage `json:"asked,omitempty"`
}

// runState reads a stored run status.
func runState(status string) (domain.RunStateName, bool) {
	state, err := domain.ParseRunState(status)
	return state, err == nil
}

// decodeRun reads a run event. It reports false for an event that is not about a
// run or whose payload cannot be read.
func decodeRun(event store.OutboxEvent) (runPayload, bool) {
	switch event.Topic {
	case topicRunCreated, topicRunStateChanged, topicRunDeleted:
	default:
		return runPayload{}, false
	}
	var run runPayload
	if err := json.Unmarshal(event.Payload, &run); err != nil || run.RunID == "" {
		return runPayload{}, false
	}
	return run, true
}

// finished reports whether the event is a run reaching a final state.
func finished(event store.OutboxEvent, run runPayload) bool {
	state, ok := runState(run.State)
	return ok && state.IsFinal() && event.Topic != topicRunDeleted
}

// runDetail returns what was read about the run, when the run is in the event's
// project. The run id comes out of the payload, so it is not trusted to be.
func runDetail(details map[string]store.OutboxRunDetail, projectID, runID string) store.OutboxRunDetail {
	if detail := details[runID]; detail.ProjectID == projectID {
		return detail
	}
	return store.OutboxRunDetail{}
}

// The payload types declare their fields in the order of their keys, which is the
// order they have always been written in: a receiver may store or hash the bytes,
// and the Record hashes an entry's details.
type runAuditDetails struct {
	Attempt       int       `json:"attempt"`
	Change        string    `json:"change"`
	ChangedAt     time.Time `json:"changed_at"`
	EventID       string    `json:"event_id"`
	JobID         string    `json:"job_id"`
	ProjectID     string    `json:"project_id"`
	RunID         string    `json:"run_id"`
	SchemaVersion string    `json:"schema_version"`
	Status        string    `json:"status"`
}

// Every webhook body and live update names its event: event_id is its public id, seq its number, which orders the
// events of one object, and version the shape of what it carries. Fields are only added.
//
// A run of any kind is told with this one. Type is the event type the subscription asked for, and Status what the run
// is now: the two differ for a dead letter sent as run.failed and an expired run sent as run.canceled.
type runWebhookPayload struct {
	Attempt       int    `json:"attempt"`
	Error         string `json:"error"`
	EventID       string `json:"event_id,omitempty"`
	FailureReason string `json:"failure_reason,omitempty"`
	// JobID is left out for a run of a pipeline or a workflow. Target names what a run of every kind is of.
	JobID string         `json:"job_id,omitempty"`
	Kind  domain.RunKind `json:"kind,omitempty"`
	// ParentRunID is the run that started this one. A run that no other run started has none.
	ParentRunID string          `json:"parent_run_id,omitempty"`
	ProjectID   string          `json:"project_id"`
	Result      json.RawMessage `json:"result"`
	// ResultRef is set when the result is kept in object storage, and Result is null then.
	ResultRef *domain.ValueRef `json:"result_ref,omitempty"`
	RunID     string           `json:"run_id"`
	Seq       int64            `json:"seq"`
	Status    string           `json:"status"`
	Target    *runTarget       `json:"target,omitempty"`
	Timestamp time.Time        `json:"timestamp"`
	Type      string           `json:"type"`
	Version   int              `json:"version"`
}

type runNotificationPayload struct {
	Attempt   int    `json:"attempt"`
	Error     string `json:"error"`
	EventType string `json:"event_type"`
	// JobID is the definition of the run, whose prefix says what it is, as Kind does.
	JobID     string         `json:"job_id"`
	Kind      domain.RunKind `json:"kind,omitempty"`
	ProjectID string         `json:"project_id"`
	RunID     string         `json:"run_id"`
	Status    string         `json:"status"`
	Timestamp time.Time      `json:"timestamp"`
}

// auditEntry records a run's creation, final state and deletion, and is nil for
// any other event. The entry's id is the event's, and it commits with the event's
// publication mark, so an event leaves exactly one entry. The creation of a run that
// somebody asked for is the entry of the trigger.
func auditEntry(event store.OutboxEvent, run runPayload) (*domain.AuditEvent, error) {
	if event.Topic == topicRunCreated {
		if asked, ok := readAsked(run.Asked, domain.RunKindJob, domain.RunKindWorkflow); ok {
			return asked.entry(event, run.JobID, run.RunID, run.State)
		}
	}
	var action, change string
	switch {
	case event.Topic == topicRunCreated:
		action, change = "run.created", "created"
	case event.Topic == topicRunDeleted:
		action, change = "run.deleted", "deleted"
	case finished(event, run):
		action, change = "run."+run.State, "state_changed"
	default:
		return nil, nil //nolint:nilnil // this event leaves no audit entry
	}
	details, err := json.Marshal(runAuditDetails{
		Attempt:       run.Attempt,
		Change:        change,
		ChangedAt:     event.CreatedAt.UTC(),
		EventID:       event.ID,
		JobID:         run.JobID,
		ProjectID:     run.ProjectID,
		RunID:         run.RunID,
		SchemaVersion: runAuditSchema,
		Status:        run.State,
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

// webhookRows builds one delivery per subscription that asks for the run's new
// state.
func (r *Relay) webhookRows(e *batchEvent, detail store.OutboxRunDetail, due time.Time) ([]store.OutboxWebhookDelivery, error) {
	change, ok := e.runChange()
	if !ok || len(e.hooks) == 0 {
		return nil, nil
	}
	rows := make([]store.OutboxWebhookDelivery, 0, len(e.hooks))
	var (
		eventType string
		payload   []byte
		err       error
	)
	for _, hook := range e.hooks {
		// Subscriptions that get the state under the same name get the same bytes.
		if hook.eventType != eventType {
			eventType = hook.eventType
			payload, err = json.Marshal(runWebhookPayload{
				Attempt:       change.Attempt,
				Error:         detail.Error,
				EventID:       domain.PublicEventID(e.event.ID),
				FailureReason: change.FailureReason,
				JobID:         change.jobID(),
				Kind:          change.Kind,
				ParentRunID:   change.ParentRunID,
				ProjectID:     e.event.ProjectID,
				Result:        detail.Result,
				ResultRef:     detail.ResultRef,
				RunID:         change.RunID,
				Seq:           e.event.Seq,
				Status:        change.State,
				Target:        change.target(),
				Timestamp:     e.event.CreatedAt.UTC(),
				Type:          eventType,
				Version:       e.event.Version,
			})
			if err != nil {
				return nil, fmt.Errorf("marshal webhook payload: %w", err)
			}
		}
		delivery := r.webhookDelivery(e.event, hook.target, payload, due)
		delivery.RunID, delivery.JobID = change.RunID, change.jobID()
		rows = append(rows, store.OutboxWebhookDelivery{
			Delivery:  delivery,
			EventType: eventType,
			ChangedAt: e.event.CreatedAt,
		})
	}
	return rows, nil
}

// webhookDelivery is the pending delivery of an event to a subscription. Its key
// is the event's and the subscription's, so a relay that handles the event again
// writes nothing.
func (r *Relay) webhookDelivery(event store.OutboxEvent, target store.OutboxWebhookTarget, payload []byte, due time.Time) domain.WebhookDelivery {
	return domain.WebhookDelivery{
		SubscriptionID: target.ID,
		ProjectID:      event.ProjectID,
		WebhookURL:     target.URL,
		RetryPolicy:    domain.WebhookRetryPolicyExponential,
		Status:         domain.WebhookStatusPending,
		MaxAttempts:    r.cfg.WebhookMaxAttempts,
		NextRetryAt:    &due,
		Payload:        payload,
		DedupeKey:      deliveryKey(event.ID, target.ID),
		EventID:        event.ID,
	}
}

// subscribedType returns the event type a subscription gets a run's new state as,
// or "" when it did not ask for it. A subscription gets one delivery per state
// change: a dead lettered run is a failed one to a subscription that names
// run.failed, and an expired run a canceled one to a subscription that names
// run.canceled.
func subscribedType(types []string, state domain.RunStateName) string {
	switch {
	case state == domain.RunStateDeadLetter && domain.SubscribedTo(types, domain.WebhookEventRunFailed):
		return domain.WebhookEventRunFailed
	case state == domain.RunStateExpired && domain.SubscribedTo(types, domain.WebhookEventRunCanceled):
		return domain.WebhookEventRunCanceled
	case domain.SubscribedTo(types, domain.RunEventType(state)):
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

// notificationRows builds one delivery per channel when a run finishes.
func notificationRows(e *batchEvent, detail store.OutboxRunDetail, due time.Time) ([]domain.NotificationDelivery, error) {
	if len(e.channels) == 0 {
		return nil, nil
	}
	state, _ := runState(e.run.State)
	eventType := notificationType(state)
	payload, err := json.Marshal(runNotificationPayload{
		Attempt:   e.run.Attempt,
		Error:     detail.Error,
		EventType: eventType,
		JobID:     e.run.JobID,
		Kind:      e.run.Kind,
		ProjectID: e.run.ProjectID,
		RunID:     e.run.RunID,
		Status:    e.run.State,
		Timestamp: e.event.CreatedAt.UTC(),
	})
	if err != nil {
		return nil, fmt.Errorf("marshal notification payload: %w", err)
	}
	return channelDeliveries(e, detail.EnvironmentID, eventType, payload, due), nil
}

// channelDeliveries is one delivery for each channel of the event that hears of the
// run's environment.
func channelDeliveries(e *batchEvent, environmentID, eventType string, payload []byte, due time.Time) []domain.NotificationDelivery {
	rows := make([]domain.NotificationDelivery, 0, len(e.channels))
	for _, channel := range e.channels {
		// A channel pinned to an environment is told only of that environment's runs.
		if channel.EnvironmentID != "" && channel.EnvironmentID != environmentID {
			continue
		}
		if channel.Type == domain.ChannelTypePagerDuty && !pagesSomeone(eventType) {
			continue
		}
		rows = append(rows, domain.NotificationDelivery{
			ChannelID:   channel.ID,
			ProjectID:   e.event.ProjectID,
			EventType:   eventType,
			Payload:     payload,
			Status:      "pending",
			MaxAttempts: notificationMaxAttempts,
			NextRetryAt: &due,
			DedupeKey:   deliveryKey(e.event.ID, channel.ID),
		})
	}
	return rows
}

// pagesSomeone reports whether an event is worth an alert in PagerDuty. A run that completed or was canceled
// needs nobody, and Strait never resolves an alert it opened.
func pagesSomeone(eventType string) bool {
	return eventType != domain.RunEventType(domain.RunStateCompleted) && eventType != domain.RunEventType(domain.RunStateCanceled)
}

// realtimeEnvelope is what a live subscriber receives. A client drops repeats by
// id, and ignores a seq lower than one it has seen for the same table and
// aggregate_id: a replaced relay can send an old batch after its successor. ID and EventID are the same public id, under
// the name the feed has always had and the one every message has.
type realtimeEnvelope struct {
	ID          string          `json:"id"`
	Seq         int64           `json:"seq"`
	Topic       string          `json:"topic"`
	Table       string          `json:"table"`
	AggregateID string          `json:"aggregate_id"`
	Action      string          `json:"action"`
	Record      json.RawMessage `json:"record"`
	Timestamp   time.Time       `json:"timestamp"`
	EventID     string          `json:"event_id,omitempty"`
	Version     int             `json:"version"`
}

// What an update names as its table. The runs of every kind are one table, and so are the waits: the record says the
// kind.
const (
	runsTable      = "runs"
	waitsTable     = "waits"
	approvalsTable = "approvals"
)

// realtimeMessage returns the live update for an event, if it has one.
func realtimeMessage(event store.OutboxEvent) (pubsub.PubSubMessage, bool) {
	var (
		feed, table string
		aggregate   domain.IDPrefix
	)
	switch event.AggregateType {
	case "run":
		feed, table, aggregate = domain.RealtimeRuns, runsTable, domain.IDPrefixRun
	case "pipeline_run":
		feed, table, aggregate = domain.RealtimePipelineRuns, runsTable, domain.IDPrefixRun
	case "event_trigger":
		feed, table, aggregate = domain.RealtimeEventTriggers, waitsTable, domain.IDPrefixRunWait
	case approvalAggregate:
		// An approval can change without its run. It goes out on the feed of the waits, which every stream reads.
		feed, table, aggregate = domain.RealtimeEventTriggers, approvalsTable, domain.IDPrefixApproval
	default:
		return pubsub.PubSubMessage{}, false
	}
	if event.ProjectID == nilUUID {
		return pubsub.PubSubMessage{}, false
	}
	action := "update"
	switch {
	case strings.HasSuffix(event.Topic, ".created"):
		action = "insert"
	case strings.HasSuffix(event.Topic, ".deleted"):
		action = "delete"
	}
	record, err := publicRecord(event)
	if err != nil {
		return pubsub.PubSubMessage{}, false
	}
	data, err := json.Marshal(realtimeEnvelope{
		ID:          domain.PublicEventID(event.ID),
		Seq:         event.Seq,
		Topic:       publicTopic(event.Topic),
		Table:       table,
		AggregateID: publicid.Encode(aggregate, event.AggregateID),
		Action:      action,
		Record:      publicid.Object(record),
		Timestamp:   event.CreatedAt.UTC(),
		EventID:     domain.PublicEventID(event.ID),
		Version:     event.Version,
	})
	if err != nil {
		return pubsub.PubSubMessage{}, false
	}
	return pubsub.PubSubMessage{Channel: domain.RealtimeChannel(event.ProjectID, feed), Data: data}, true
}

// runStatusMessage is what a run's stream receives for one state change. A client
// ignores a seq lower than one it has seen.
type runStatusMessage struct {
	Type      string    `json:"type"`
	RunID     string    `json:"run_id"`
	JobID     string    `json:"job_id"`
	ProjectID string    `json:"project_id"`
	From      string    `json:"from"`
	To        string    `json:"to"`
	Error     string    `json:"error,omitempty"`
	Seq       int64     `json:"seq"`
	Timestamp time.Time `json:"timestamp"`
	EventID   string    `json:"event_id,omitempty"`
	Version   int       `json:"version"`
}

// reportsError reports whether the run's stream is told the error of this state.
func reportsError(run runPayload) bool {
	return run.State == string(domain.RunStateFailed)
}

// statusMessage returns the update for the run's own stream. The channel is named
// by the run alone, so the message names the project of the event row, which the
// stream compares with the run it serves.
func statusMessage(e *batchEvent) (pubsub.PubSubMessage, bool) {
	if e.event.Topic != topicRunStateChanged || !e.fansOut() || e.run.RunID != e.event.AggregateID {
		return pubsub.PubSubMessage{}, false
	}
	data, err := json.Marshal(runStatusMessage{
		Type:      "status_change",
		RunID:     publicid.Encode(domain.IDPrefixRun, e.run.RunID),
		JobID:     publicid.Target(e.run.Kind, e.run.JobID),
		ProjectID: e.event.ProjectID,
		From:      e.run.FromState,
		To:        e.run.State,
		Error:     e.runError,
		Seq:       e.event.Seq,
		Timestamp: e.event.CreatedAt.UTC(),
		EventID:   domain.PublicEventID(e.event.ID),
		Version:   e.event.Version,
	})
	if err != nil {
		return pubsub.PubSubMessage{}, false
	}
	return pubsub.PubSubMessage{Channel: domain.RunStreamChannel(e.run.RunID), Data: data}, true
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

func decodeCachePayload(data []byte) (cachePayload, bool) {
	var payload cachePayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return cachePayload{}, false
	}
	return payload, true
}

// cacheKeys maps a cache aggregate to the cached value it makes stale. The
// namespaces are the ones the strong cache policies declare.
var cacheKeys = map[string]struct {
	namespace string
	key       func(cachePayload) string
	// clocked is set when the API writes this namespace's barriers with the time
	// of the change, not the row's cache_version, which a deleted row cannot
	// advance: the relay's barrier then has to be as new as the clock.
	clocked bool
	// clearedAs is the namespace that tells the API servers that the value is gone
	// from Redis, so each forgets only its own copy.
	clearedAs string
}{
	"api_key":      {namespace: "authn_keys", key: func(p cachePayload) string { return p.KeyHash }},
	"project_role": {namespace: "permission_project", clearedAs: "permission_project_cleared", key: func(p cachePayload) string { return p.ProjectID }},
	"member_permission": {namespace: "permission", clocked: true, key: func(p cachePayload) string {
		if p.ProjectID == "" || p.UserID == "" {
			return ""
		}
		return p.ProjectID + "\x00" + p.UserID
	}},
	"project_quota": {namespace: "quota", key: func(p cachePayload) string { return p.ProjectID }},
	"job":           {namespace: "worker_job", key: func(p cachePayload) string { return p.ID }},
	"job_dependency": {namespace: "api_job_dependencies", key: func(p cachePayload) string {
		if p.JobID == "" {
			return ""
		}
		return p.JobID + "\x00" + strconv.Itoa(jobDependencyListLimit) + "\x00"
	}},
}

// projectStateTopics are the project changes that alter what the API's project
// state gate answers.
var projectStateTopics = []string{"project.suspended", "project.resumed", "project.deleted", "project.revived"}

// isProjectStateTopic reports whether topic is a project change that alters what
// the API's project state gate answers.
func isProjectStateTopic(topic string) bool {
	switch topic {
	case "project.suspended", "project.resumed", "project.deleted", "project.revived":
		return true
	default:
		return false
	}
}

// staleEntry is the cached value an event makes stale.
type staleEntry struct {
	namespace, key string
	version        int64
	// clocked and clearedAs are the namespace's in cacheKeys.
	clocked   bool
	clearedAs string
}

// invalidation returns the cache entry an event makes stale, or nil: for a topic
// that makes none, and for a row with no addressable key.
func invalidation(event store.OutboxEvent) *staleEntry {
	if isProjectStateTopic(event.Topic) {
		if event.ProjectID == "" {
			return nil
		}
		return &staleEntry{namespace: domain.ProjectStateCacheNamespace, key: event.ProjectID, version: event.CreatedAt.UnixNano()}
	}
	aggregate, isCache := strings.CutPrefix(event.Topic, cacheTopicPrefix)
	if !isCache {
		return nil
	}
	target, known := cacheKeys[aggregate]
	if !known {
		return nil
	}
	payload, ok := decodeCachePayload(event.Payload)
	if !ok {
		return nil
	}
	key := target.key(payload)
	if key == "" {
		return nil
	}
	version := payload.Version
	if version <= 0 {
		version = event.CreatedAt.UnixNano()
	}
	return &staleEntry{namespace: target.namespace, key: key, version: version, clocked: target.clocked, clearedAs: target.clearedAs}
}

// broadcast publishes live updates and cache invalidations in event order. Both
// are best effort: a client reads current state when it reconnects and every
// cached value expires, so a Redis outage must not hold back delivery rows.
func (r *Relay) broadcast(ctx context.Context, delivered []*batchEvent) {
	ctx, cancel := context.WithTimeout(ctx, broadcastTimeout)
	defer cancel()

	var (
		messages []pubsub.PubSubMessage
		stale    []domain.CacheInvalidation
	)
	for _, e := range delivered {
		if message, ok := realtimeMessage(e.event); ok {
			messages = append(messages, message)
		}
		if message, ok := statusMessage(e); ok {
			messages = append(messages, message)
		}
		if e.stale != nil {
			stale = append(stale, domain.CacheInvalidation{Namespace: e.stale.namespace, Key: e.stale.key, Version: e.stale.version})
		}
	}
	if r.cfg.Cache != nil && len(stale) > 0 {
		if err := r.cfg.Cache.PublishInvalidations(ctx, stale); err != nil {
			recordSinkError(ctx, sinkCache)
			r.cfg.Logger.Warn("publish cache invalidations", "count", len(stale), "error", err)
		}
	}
	if r.cfg.Realtime == nil || len(messages) == 0 {
		return
	}
	if err := r.cfg.Realtime.PublishBatch(pubsub.InBackground(ctx), messages); err != nil {
		recordSinkError(ctx, sinkRealtime)
		r.cfg.Logger.Warn("publish realtime events", "count", len(messages), "error", err)
	}
}

// wakeSLOs asks for an early evaluation of the jobs whose runs finished.
func (r *Relay) wakeSLOs(delivered []*batchEvent) {
	if r.cfg.SLO == nil {
		return
	}
	woken := map[string]bool{}
	for _, e := range delivered {
		if !e.finished() || e.run.JobID == "" || woken[e.run.JobID] {
			continue
		}
		woken[e.run.JobID] = true
		r.cfg.SLO.Wake(e.run.JobID)
	}
}
