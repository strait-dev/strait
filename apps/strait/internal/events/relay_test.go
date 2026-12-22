package events

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/publicid"
	"strait/internal/pubsub"
	"strait/internal/store"
	"strait/internal/testutil"
)

// relayMemory is an in-memory Store. A transaction that returns an error
// restores the rows it wrote, which is what a savepoint does.
type relayMemory struct {
	waits         map[string]store.OutboxEventWait
	events        []store.OutboxEvent
	published     map[string]bool
	exported      map[string]bool
	outcomes      map[string]store.OutboxOutcome
	dead          []store.OutboxEvent
	webhooks      []domain.WebhookDelivery
	notifications []domain.NotificationDelivery
	audits        []domain.AuditEvent
	drainRuns     []store.OutboxLogDrainRun

	// drainProjects are the projects that have a log drain.
	drainProjects []string

	subscriptions []domain.WebhookSubscription
	channels      []domain.NotificationChannel
	backlog       store.OutboxBacklog
	doneBefore    time.Time
	failedBefore  time.Time
	details       map[string]store.OutboxRunDetail
	// facts and filters are what is stored about runs and subscriptions, and factReads the runs each read asked for.
	facts     map[string]RunFacts
	filters   map[string]SubscriptionFilter
	factReads [][]string
	entries   []domain.AuditEvent
	samples   []store.JobRunSample

	// owed is event_sink_owed, and limited counts the transactions that shortened
	// their time limits.
	owed    []store.OwedSinkEvent
	limited int

	// fail names a call that returns its error: "audit", "webhook",
	// "notification", "job stats", "log drain", "entries" or "mark".
	fail map[string]error

	// fencesRaised counts the fences raised through the store's pool.
	fencesRaised int
	// replaced makes every fence stale, as another relay taking over does.
	replaced bool

	// arriving is committed while the first pass that reads events is running.
	arriving []store.OutboxEvent

	// batches is the size of every batch a pass read.
	batches []int
	// appends is the size of every append tried, rolled back or not.
	appends []int
	// refused is the subject of an entry the Record will not take.
	refused string
	// beforeAppend runs as the Record append starts.
	beforeAppend func()

	// depth is the number of transactions open, and savepoints the number of
	// nested ones that were opened.
	depth, savepoints int
	// targetReads counts the reads of delivery targets.
	targetReads int
	// detailIDs and resultIDs are the runs each read of run details asked for,
	// and asked for the result of.
	detailIDs, resultIDs [][]string
	// webhookInserts and notificationInserts are the size of every insert tried.
	webhookInserts, notificationInserts []int
	// poisoned is a run whose webhook deliveries cannot be inserted.
	poisoned string

	steps  map[string]store.OutboxStepRun
	stages map[string]store.OutboxStepStage
	// stepReads are the step runs each read of step runs asked for.
	stepReads [][]string

	// timeline is the run_events rows, and batch the row of event_export_batch.
	timeline []store.OutboxRunEvent
	batch    store.ExportBatch
	// batchesOpened counts the export batches written down.
	batchesOpened int
	// beforeTx, beforeCommit and afterCommit run around every outermost transaction.
	// An error of the first two rolls it back, and one of the last is its lost answer.
	beforeTx, beforeCommit, afterCommit func() error
}

var _ Store = (*relayMemory)(nil)

func newRelayMemory() *relayMemory {
	return &relayMemory{
		published: map[string]bool{},
		exported:  map[string]bool{},
		outcomes:  map[string]store.OutboxOutcome{},
		fail:      map[string]error{},
	}
}

func (m *relayMemory) InTx(_ context.Context, fn func(Store) error) error {
	webhooks, notifications, audits := len(m.webhooks), len(m.notifications), len(m.audits)
	samples := len(m.samples)
	drainRuns := len(m.drainRuns)
	published, outcomes := maps.Clone(m.published), maps.Clone(m.outcomes)
	exported, batch, dead := maps.Clone(m.exported), m.batch, len(m.dead)
	owed := slices.Clone(m.owed)
	outermost := m.depth == 0
	if !outermost {
		m.savepoints++
	} else if m.beforeTx != nil {
		if err := m.beforeTx(); err != nil {
			return err
		}
	}
	m.depth++
	defer func() { m.depth-- }()
	err := fn(m)
	if err == nil && outermost && m.beforeCommit != nil {
		err = m.beforeCommit()
	}
	if err != nil {
		m.webhooks, m.notifications, m.audits = m.webhooks[:webhooks], m.notifications[:notifications], m.audits[:audits]
		m.drainRuns = m.drainRuns[:drainRuns]
		m.published, m.outcomes = published, outcomes
		m.exported, m.batch, m.dead = exported, batch, m.dead[:dead]
		m.samples = m.samples[:samples]
		m.owed = owed
		return err
	}
	if outermost && m.afterCommit != nil {
		return m.afterCommit()
	}
	return nil
}

func (m *relayMemory) EnterPlatformScope(context.Context) error { return nil }
func (m *relayMemory) AcquireOutboxFence(context.Context, store.SystemScope) (int64, error) {
	m.fencesRaised++
	return 1, nil
}

func (m *relayMemory) HoldOutboxFence(context.Context, store.SystemScope, int64) error {
	if m.replaced {
		return store.ErrOutboxFenceLost
	}
	return nil
}

func (m *relayMemory) KeepWrites() Store { return m }

func (m *relayMemory) FlushKept(context.Context) error { return nil }

// ListPendingOutboxEvents mirrors the query: unpublished, not failed, due, and
// not behind an earlier row of the same aggregate that is backing off.
func (m *relayMemory) ListPendingOutboxEvents(_ context.Context, _ store.SystemScope, limit int) ([]store.OutboxEvent, error) {
	var out []store.OutboxEvent
	waiting := map[aggregateKey]bool{}
	for i := range m.events {
		event := m.events[i]
		if m.published[event.ID] || m.outcomes[event.ID].Failed {
			continue
		}
		key := aggregateKey{projectID: event.ProjectID, kind: event.AggregateType, id: event.AggregateID}
		if next := m.outcomes[event.ID].NextAttemptAt; next != nil && next.After(time.Now()) {
			waiting[key] = true
			continue
		}
		if waiting[key] || len(out) == limit {
			continue
		}
		event.Attempts = m.outcomes[event.ID].Attempts
		for i := range m.owed {
			o := &m.owed[i]
			if !o.Failed && (aggregateKey{projectID: o.ProjectID, kind: o.AggregateType, id: o.AggregateID}) == key {
				event.OwedSinks = append(event.OwedSinks, o.Sink)
			}
		}
		out = append(out, event)
	}
	if len(out) > 0 {
		m.batches = append(m.batches, len(out))
		m.events = append(m.events, m.arriving...)
		m.arriving = nil
	}
	return out, nil
}

func (m *relayMemory) MarkOutboxEvents(_ context.Context, _ store.SystemScope, outcomes []store.OutboxOutcome, exportDone bool) error {
	if err := m.fail["mark"]; err != nil {
		return err
	}
	for _, outcome := range outcomes {
		m.outcomes[outcome.ID] = outcome
		if outcome.Error == "" {
			m.published[outcome.ID] = true
			if exportDone || outcome.ExportDone {
				m.exported[outcome.ID] = true
			}
		}
	}
	return nil
}

func (m *relayMemory) LimitSinkWrites(context.Context) error {
	m.limited++
	return nil
}

func (m *relayMemory) NoteOwedSinks(_ context.Context, _ store.SystemScope, owed []store.OwedSinkEvent, _ time.Time) error {
	m.owed = append(m.owed, owed...)
	return nil
}

// ListOwedSinkEvents mirrors the query: due, and the first of its aggregate.
func (m *relayMemory) ListOwedSinkEvents(_ context.Context, _ store.SystemScope, sink string, now time.Time, limit int) ([]store.OwedSinkEvent, error) {
	same := func(a, b store.OwedSinkEvent) bool {
		return a.ProjectID == b.ProjectID && a.AggregateType == b.AggregateType && a.AggregateID == b.AggregateID
	}
	live := lo.Filter(m.owed, func(o store.OwedSinkEvent, _ int) bool { return o.Sink == sink && !o.Failed })
	due := lo.Filter(live, func(o store.OwedSinkEvent, _ int) bool {
		return !o.NextAttemptAt.After(now) && !slices.ContainsFunc(live, func(e store.OwedSinkEvent) bool { return same(e, o) && e.Seq < o.Seq })
	})
	slices.SortFunc(due, func(a, b store.OwedSinkEvent) int {
		return cmp.Or(a.NextAttemptAt.Compare(b.NextAttemptAt), cmp.Compare(a.Seq, b.Seq))
	})
	due = due[:min(len(due), limit)]
	for i := range due {
		if event, ok := lo.Find(m.events, func(e store.OutboxEvent) bool { return e.ID == due[i].EventID }); ok {
			due[i].Event = &event
		}
	}
	return due, nil
}

func (m *relayMemory) SettleOwedSinkEvents(
	_ context.Context, _ store.SystemScope, sink string, done []string, failed []store.OwedSinkEvent, _ time.Time,
) error {
	if err := m.fail["settle owed"]; err != nil {
		return err
	}
	m.owed = lo.FilterMap(m.owed, func(o store.OwedSinkEvent, _ int) (store.OwedSinkEvent, bool) {
		if o.Sink != sink {
			return o, true
		}
		if tried, ok := lo.Find(failed, func(f store.OwedSinkEvent) bool { return f.EventID == o.EventID }); ok {
			return tried, true
		}
		return o, !slices.Contains(done, o.EventID)
	})
	return nil
}

func (m *relayMemory) OldestOwedSinkEvents(context.Context, store.SystemScope, []string) (map[string]time.Time, error) {
	oldest := map[string]time.Time{}
	for i := range m.owed {
		o := &m.owed[i]
		if !o.Failed {
			oldest[o.Sink] = o.NextAttemptAt
		}
	}
	return oldest, nil
}

func (m *relayMemory) ListUnexportedOutboxEvents(_ context.Context, _ store.SystemScope, maxVersion, limit int) ([]store.OutboxEvent, error) {
	var out []store.OutboxEvent
	for i := range m.events {
		event := m.events[i]
		if m.published[event.ID] && !m.exported[event.ID] && event.Version <= maxVersion && len(out) < limit {
			out = append(out, event)
		}
	}
	return out, nil
}

func (m *relayMemory) ReadExportBatch(context.Context, store.SystemScope) (store.ExportBatch, error) {
	return m.batch, nil
}

func (m *relayMemory) OpenExportBatch(_ context.Context, _ store.SystemScope, batch store.ExportBatch) (store.ExportBatch, error) {
	if m.batch.ID != "" {
		return store.ExportBatch{}, errors.New("a batch is open")
	}
	m.batchesOpened++
	batch.ID = fmt.Sprintf("batch-%d", m.batchesOpened)
	batch.OpenedAt = time.Now()
	m.batch = batch
	return batch, nil
}

func (m *relayMemory) SplitExportBatch(_ context.Context, _ store.SystemScope, batchID, table string) error {
	if m.batch.ID != batchID {
		return errors.New("the batch is not open")
	}
	m.batch.SplitTables = append(slices.Clone(m.batch.SplitTables), table)
	return nil
}

func (m *relayMemory) CloseExportBatch(_ context.Context, _ store.SystemScope, batchID string, left []string) error {
	if m.batch.ID != batchID {
		return errors.New("the batch is not open")
	}
	cursor := m.batch.Cursor
	m.batch = store.ExportBatch{}
	if len(left) > 0 {
		m.batch = store.ExportBatch{Kind: store.ExportBatchTimeline, EventIDs: left, Cursor: cursor}
	}
	return nil
}

func (m *relayMemory) ListExportBatchEvents(_ context.Context, _ store.SystemScope, ids []string) ([]store.OutboxEvent, error) {
	return lo.Filter(m.events, func(e store.OutboxEvent, _ int) bool {
		return slices.Contains(ids, e.ID) && !m.exported[e.ID]
	}), nil
}

func (m *relayMemory) ListExportBatchRunEvents(_ context.Context, _ store.SystemScope, ids []string) ([]store.OutboxRunEvent, error) {
	return m.timelinePage(func(e store.OutboxRunEvent) bool { return slices.Contains(ids, e.ID) }), nil
}

func (m *relayMemory) MarkOutboxExported(_ context.Context, _ store.SystemScope, ids []string) error {
	for _, id := range ids {
		m.exported[id] = true
	}
	return nil
}

func (m *relayMemory) RecordDeadExport(_ context.Context, _ store.ProjectScope, e store.OutboxEvent, _ string) error {
	m.dead = append(m.dead, e)
	return nil
}

func (m *relayMemory) ReadOutboxBacklog(context.Context, store.SystemScope) (store.OutboxBacklog, error) {
	return m.backlog, nil
}

func (m *relayMemory) EnsureOutboxPartitions(context.Context, store.SystemScope, time.Time, int) error {
	return nil
}

func (m *relayMemory) PruneOutbox(_ context.Context, _ store.SystemScope, doneBefore, failedBefore time.Time) (int, error) {
	m.doneBefore, m.failedBefore = doneBefore, failedBefore
	return 0, nil
}

// ListOutboxRunDetails mirrors the query: a result comes back only for the runs
// it was asked for.
func (m *relayMemory) ListOutboxRunDetails(_ context.Context, _ store.SystemScope, runIDs, withResult []string, _ bool) (map[string]store.OutboxRunDetail, error) {
	m.detailIDs = append(m.detailIDs, slices.Clone(runIDs))
	m.resultIDs = append(m.resultIDs, slices.Clone(withResult))
	details := maps.Clone(m.details)
	for id := range details {
		detail := details[id]
		if !slices.Contains(withResult, id) {
			detail.Result = nil
			details[id] = detail
		}
	}
	return details, nil
}

func (m *relayMemory) ListRunFacts(_ context.Context, _ store.SystemScope, runIDs []string) (map[string]RunFacts, error) {
	m.factReads = append(m.factReads, slices.Clone(runIDs))
	return lo.PickByKeys(m.facts, runIDs), m.fail["facts"]
}

func (m *relayMemory) ListSubscriptionFilters(_ context.Context, _ store.SystemScope, ids []string) (map[string]SubscriptionFilter, error) {
	return lo.PickByKeys(m.filters, ids), m.fail["filters"]
}

func (m *relayMemory) ListOutboxStepRuns(_ context.Context, _ store.SystemScope, stepRunIDs []string) (map[string]store.OutboxStepRun, error) {
	m.stepReads = append(m.stepReads, slices.Clone(stepRunIDs))
	return maps.Clone(m.steps), nil
}

func (m *relayMemory) ListOutboxStepStages(_ context.Context, _ store.SystemScope, stepRunIDs []string) (map[string]store.OutboxStepStage, error) {
	if err := m.fail["stages"]; err != nil {
		return nil, err
	}
	return lo.PickByKeys(m.stages, stepRunIDs), nil
}

func (m *relayMemory) ListOutboxEventWaits(_ context.Context, _ store.SystemScope, triggerIDs []string) (map[string]store.OutboxEventWait, error) {
	found := map[string]store.OutboxEventWait{}
	for _, id := range triggerIDs {
		if wait, ok := m.waits[id]; ok {
			found[id] = wait
		}
	}
	return found, nil
}

func (m *relayMemory) ListOutboxRunEvents(_ context.Context, _ store.SystemScope, runIDs []string, after store.OutboxRunEvent, limit int) ([]store.OutboxRunEvent, error) {
	page := m.timelinePage(func(e store.OutboxRunEvent) bool {
		return slices.Contains(runIDs, e.RunID) && (after.RunID == "" || compareRunEvents(e, after) > 0)
	})
	return page[:min(len(page), limit)], nil
}

func (m *relayMemory) ListOutboxSinkTargets(_ context.Context, _ store.SystemScope, projectIDs []string) (store.OutboxSinkTargets, error) {
	m.targetReads++
	var targets store.OutboxSinkTargets
	for i := range m.subscriptions {
		sub := m.subscriptions[i]
		if sub.Active && slices.Contains(projectIDs, sub.ProjectID) {
			targets.Webhooks = append(targets.Webhooks, store.OutboxWebhookTarget{
				ID: sub.ID, ProjectID: sub.ProjectID, URL: sub.WebhookURL, EventTypes: sub.EventTypes,
			})
		}
	}
	for i := range m.channels {
		channel := m.channels[i]
		if channel.Enabled && slices.Contains(projectIDs, channel.ProjectID) {
			targets.Channels = append(targets.Channels, store.OutboxChannelTarget{ID: channel.ID, ProjectID: channel.ProjectID, EnvironmentID: channel.EnvironmentID, Type: channel.ChannelType})
		}
	}
	for _, project := range m.drainProjects {
		if slices.Contains(projectIDs, project) {
			targets.LogDrainProjects = append(targets.LogDrainProjects, project)
		}
	}
	return targets, nil
}

func (m *relayMemory) CreateOutboxLogDrainRuns(_ context.Context, _ store.SystemScope, runs []store.OutboxLogDrainRun) error {
	if err := m.fail["log drain"]; err != nil {
		return err
	}
	m.drainRuns = append(m.drainRuns, runs...)
	return nil
}

func (m *relayMemory) CreateOutboxWebhookDeliveries(_ context.Context, _ store.SystemScope, deliveries []store.OutboxWebhookDelivery) error {
	m.webhookInserts = append(m.webhookInserts, len(deliveries))
	if err := m.fail["webhook"]; err != nil {
		return err
	}
	for i := range deliveries {
		d := deliveries[i]
		if m.poisoned != "" && d.Delivery.RunID == m.poisoned {
			return errors.New("the delivery cannot be inserted")
		}
	}
	for i := range deliveries {
		d := deliveries[i]
		m.webhooks = append(m.webhooks, d.Delivery)
	}
	return nil
}

func (m *relayMemory) CreateOutboxNotificationDeliveries(_ context.Context, _ store.SystemScope, deliveries []domain.NotificationDelivery) error {
	m.notificationInserts = append(m.notificationInserts, len(deliveries))
	if err := m.fail["notification"]; err != nil {
		return err
	}
	m.notifications = append(m.notifications, deliveries...)
	return nil
}

func (m *relayMemory) FoldJobRunStats(_ context.Context, _ store.SystemScope, samples []store.JobRunSample) error {
	if err := m.fail["job stats"]; err != nil {
		return err
	}
	m.samples = append(m.samples, samples...)
	return nil
}

func (m *relayMemory) ListRecordRanges(_ context.Context, _ store.SystemScope, ranges []store.RecordRange) ([]domain.AuditEvent, error) {
	if err := m.fail["entries"]; err != nil {
		return nil, err
	}
	var found []domain.AuditEvent
	for i := range m.entries {
		entry := m.entries[i]
		chain := cmp.Or(entry.ProjectID, uuid.Nil.String())
		if slices.ContainsFunc(ranges, func(r store.RecordRange) bool {
			return r.ProjectID == chain && entry.Seq >= r.FirstSeq && entry.Seq <= r.LastSeq
		}) {
			found = append(found, entry)
		}
	}
	return found, nil
}

func (m *relayMemory) AppendAuditEventsUnannounced(_ context.Context, events ...*domain.AuditEvent) error {
	if m.beforeAppend != nil {
		m.beforeAppend()
	}
	m.appends = append(m.appends, len(events))
	if err := m.fail["audit"]; err != nil {
		return err
	}
	for _, ev := range events {
		if m.refused != "" && ev.ResourceID == m.refused {
			return errors.New("the record refused the entry")
		}
	}
	for _, ev := range events {
		m.audits = append(m.audits, *ev)
	}
	return nil
}

// timelinePage returns the timeline rows that match, in the order of the query.
func (m *relayMemory) timelinePage(match func(store.OutboxRunEvent) bool) []store.OutboxRunEvent {
	page := lo.Filter(m.timeline, func(e store.OutboxRunEvent, _ int) bool { return match(e) })
	slices.SortFunc(page, compareRunEvents)
	return page
}

func compareRunEvents(a, b store.OutboxRunEvent) int {
	return cmp.Or(cmp.Compare(a.RunID, b.RunID), a.CreatedAt.Compare(b.CreatedAt), cmp.Compare(a.ID, b.ID))
}

// relayRecorder keeps the feed messages apart from the ones for a run's own
// stream.
type relayRecorder struct {
	messages      []pubsub.PubSubMessage
	statuses      []pubsub.PubSubMessage
	invalidations []string
	woken         []string
}

func (r *relayRecorder) PublishBatch(_ context.Context, messages []pubsub.PubSubMessage) error {
	for _, message := range messages {
		if strings.HasPrefix(message.Channel, domain.RunStreamChannel("")) {
			r.statuses = append(r.statuses, message)
			continue
		}
		r.messages = append(r.messages, message)
	}
	return nil
}

func (r *relayRecorder) PublishInvalidations(_ context.Context, stale []domain.CacheInvalidation) error {
	for _, entry := range stale {
		r.invalidations = append(r.invalidations, entry.Namespace+"/"+entry.Key)
	}
	return nil
}

func (r *relayRecorder) Wake(jobID string) { r.woken = append(r.woken, jobID) }

func newTestRelay(t *testing.T, memory *relayMemory, configure ...func(*Config)) (*Relay, *relayRecorder) {
	t.Helper()
	sinks := &relayRecorder{}
	cfg := Config{
		Store:    memory,
		Dial:     func(context.Context) (Listener, error) { return nil, errors.New("not dialed in unit tests") },
		Realtime: sinks,
		Cache:    sinks,
		SLO:      sinks,
		Logger:   slog.New(slog.DiscardHandler),
	}
	for _, apply := range configure {
		apply(&cfg)
	}
	relay, err := NewRelay(cfg)
	require.NoError(t, err)
	return relay, sinks
}

// relayRunEvent is the row the capture triggers write for a run.
func relayRunEvent(t *testing.T, seq int, projectID, runID, topic, state string) store.OutboxEvent {
	t.Helper()
	payload, err := json.Marshal(runPayload{
		RunID:     runID,
		JobID:     testutil.ID("relay-job"),
		ProjectID: projectID,
		State:     state,
		Attempt:   1,
	})
	require.NoError(t, err)
	return store.OutboxEvent{
		Seq:           int64(seq),
		ID:            uuid.Must(uuid.NewV7()).String(),
		ProjectID:     projectID,
		Topic:         topic,
		AggregateType: "run",
		AggregateID:   runID,
		Payload:       payload,
		CreatedAt:     time.Now(),
		Version:       1,
	}
}

func relaySubscription(projectID, url string, types ...string) domain.WebhookSubscription {
	return domain.WebhookSubscription{
		ID:         testutil.ID("relay-sub-" + projectID),
		ProjectID:  projectID,
		WebhookURL: url,
		EventTypes: types,
		Active:     true,
	}
}

func relayChannel(projectID string) domain.NotificationChannel {
	return domain.NotificationChannel{ID: testutil.ID("relay-channel-" + projectID), ProjectID: projectID, Enabled: true}
}

// envelopeIDs are the ids of the events, as the outbox has them, that the live updates name.
func envelopeIDs(t *testing.T, messages []pubsub.PubSubMessage) []string {
	t.Helper()
	ids := make([]string, 0, len(messages))
	for _, message := range messages {
		var envelope realtimeEnvelope
		require.NoError(t, json.Unmarshal(message.Data, &envelope))
		ids = append(ids, publicid.UUID(envelope.ID))
	}
	return ids
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestRelayFanOut(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-fanout-project")
	run := testutil.ID("relay-fanout-run")

	t.Run("EVT-027 one delivery row per match, in one pass", func(t *testing.T) {
		memory := newRelayMemory()
		memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://example.com/hook", "run.completed")}
		memory.channels = []domain.NotificationChannel{relayChannel(project)}
		memory.events = []store.OutboxEvent{relayRunEvent(t, 1, project, run, topicRunStateChanged, "completed")}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		require.Len(t, memory.webhooks, 1)
		require.Len(t, memory.notifications, 1)
		require.Len(t, memory.audits, 1)
		assert.Len(t, sinks.messages, 1)
		assert.True(t, memory.published[memory.events[0].ID])
		assert.Equal(t, []int{1}, memory.batches)
		assert.Equal(t, domain.WebhookStatusPending, memory.webhooks[0].Status)
		assert.Equal(t, "run.completed", memory.notifications[0].EventType)
		assert.Equal(t, "run.completed", memory.audits[0].Action)
		assert.Equal(t, memory.events[0].ID, memory.audits[0].ID)
		assert.Equal(t, []string{testutil.ID("relay-job")}, sinks.woken)
	})

	t.Run("EVT-028 no matching sink still publishes", func(t *testing.T) {
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{relayRunEvent(t, 1, project, run, topicRunStateChanged, "queued")}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		assert.Empty(t, memory.webhooks)
		assert.Empty(t, memory.notifications)
		assert.Empty(t, memory.audits)
		assert.Empty(t, sinks.woken)
		assert.Len(t, sinks.messages, 1)
		assert.True(t, memory.published[memory.events[0].ID])
	})
}

func TestRelayFeedsLogDrains(t *testing.T) {
	t.Parallel()
	project, other := testutil.ID("relay-drain-project"), testutil.ID("relay-drain-other")
	runA, runB := testutil.ID("relay-drain-run-a"), testutil.ID("relay-drain-run-b")

	t.Run("EVT-027 finished runs are fed in order, once, with the pass", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		memory.drainProjects = []string{project}
		memory.events = []store.OutboxEvent{
			relayRunEvent(t, 1, project, runA, topicRunCreated, "queued"),
			relayRunEvent(t, 2, project, runB, topicRunStateChanged, "failed"),
			relayRunEvent(t, 3, project, runA, topicRunStateChanged, "completed"),
			relayRunEvent(t, 4, project, runA, topicRunDeleted, "completed"),
		}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))
		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []store.OutboxLogDrainRun{
			{ProjectID: project, RunID: runB, EventID: memory.events[1].ID, EventSeq: 2, EventVersion: 1},
			{ProjectID: project, RunID: runA, EventID: memory.events[2].ID, EventSeq: 3, EventVersion: 1},
		}, memory.drainRuns)
	})

	t.Run("EVT-028 a project without a drain feeds nothing", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		memory.drainProjects = []string{other}
		memory.events = []store.OutboxEvent{relayRunEvent(t, 1, project, runA, topicRunStateChanged, "completed")}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Empty(t, memory.drainRuns)
		assert.True(t, memory.published[memory.events[0].ID])
	})

	t.Run("EVT-038 the feed row carries the event's project", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		memory.drainProjects = []string{project, other}
		event := relayRunEvent(t, 1, project, runA, topicRunStateChanged, "completed")
		event.Payload = bytes.ReplaceAll(event.Payload, []byte(project), []byte(other))
		memory.events = []store.OutboxEvent{event}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []store.OutboxLogDrainRun{{
			ProjectID: project, RunID: runA, EventID: event.ID, EventSeq: 1, EventVersion: 1,
		}}, memory.drainRuns)
	})

	t.Run("EVT-034 EVT-239 a feed that cannot be written is owed the run, and the others get it", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		memory.drainProjects = []string{project}
		memory.channels = []domain.NotificationChannel{relayChannel(project)}
		memory.fail["log drain"] = errors.New("the feed is unavailable")
		memory.events = []store.OutboxEvent{relayRunEvent(t, 1, project, runA, topicRunStateChanged, "completed")}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Len(t, memory.notifications, 1)
		assert.Len(t, memory.audits, 1)
		assert.True(t, memory.published[memory.events[0].ID])
		require.Len(t, memory.owed, 1)
		assert.Equal(t, sinkLogDrain, memory.owed[0].Sink)
		assert.Equal(t, "log drain feed: failed", memory.owed[0].Error)
	})
}

func TestRelayNeverCallsACustomerEndpoint(t *testing.T) {
	t.Parallel()
	t.Run("EVT-026 delivery is a pending row, not a request", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int32
		endpoint := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
		t.Cleanup(endpoint.Close)

		project := testutil.ID("relay-endpoint-project")
		memory := newRelayMemory()
		memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, endpoint.URL, "run.failed")}
		memory.events = []store.OutboxEvent{relayRunEvent(t, 1, project, testutil.ID("relay-endpoint-run"), topicRunStateChanged, "failed")}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		require.Len(t, memory.webhooks, 1)
		assert.Equal(t, endpoint.URL, memory.webhooks[0].WebhookURL)
		assert.Zero(t, calls.Load())
	})
}

func TestRelayKeepsProjectsApart(t *testing.T) {
	t.Parallel()
	t.Run("EVT-038 SEC-011 every sink carries the event's project", func(t *testing.T) {
		t.Parallel()
		projectA, projectB := testutil.ID("relay-tenant-a"), testutil.ID("relay-tenant-b")
		memory := newRelayMemory()
		memory.subscriptions = []domain.WebhookSubscription{
			relaySubscription(projectA, "https://a.example.com", "*"),
			relaySubscription(projectB, "https://b.example.com", "*"),
		}
		memory.channels = []domain.NotificationChannel{relayChannel(projectA), relayChannel(projectB)}
		event := relayRunEvent(t, 1, projectA, testutil.ID("relay-tenant-run"), topicRunStateChanged, "completed")
		// A payload that claims another project changes nothing.
		event.Payload = bytes.ReplaceAll(event.Payload, []byte(projectA), []byte(projectB))
		memory.events = []store.OutboxEvent{event}
		analytics := &relayAnalytics{healthy: true}
		relay, sinks := newTestRelay(t, memory, func(c *Config) { c.Analytics = analytics })

		require.NoError(t, relay.Drain(context.Background()))
		require.NoError(t, relay.ExportPending(context.Background()))

		require.Len(t, memory.webhooks, 1)
		require.Len(t, memory.notifications, 1)
		require.Len(t, memory.audits, 1)
		require.Len(t, sinks.messages, 1)
		require.Len(t, sinks.statuses, 1)
		require.Len(t, analytics.rows, 1)
		assert.Equal(t, projectA, memory.webhooks[0].ProjectID)
		assert.Equal(t, "https://a.example.com", memory.webhooks[0].WebhookURL)
		assert.Equal(t, projectA, memory.notifications[0].ProjectID)
		assert.Equal(t, projectA, memory.audits[0].ProjectID)
		assert.Equal(t, domain.RealtimeChannel(projectA, domain.RealtimeRuns), sinks.messages[0].Channel)
		assert.Equal(t, domain.RunStreamChannel(event.AggregateID), sinks.statuses[0].Channel)
		assert.Contains(t, string(sinks.statuses[0].Data), `"project_id":"`+projectA+`"`)
		assert.NotContains(t, string(sinks.statuses[0].Data), projectB)
		assert.Equal(t, projectA, analytics.rows[0].ProjectID)
	})
	t.Run("EVT-038 a run of another project lends nothing to a delivery", func(t *testing.T) {
		t.Parallel()
		project := testutil.ID("relay-tenant-a")
		runID := testutil.ID("relay-foreign-run")
		memory := newRelayMemory()
		memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://a.example.com", "*")}
		memory.channels = []domain.NotificationChannel{relayChannel(project)}
		memory.details = map[string]store.OutboxRunDetail{runID: {
			ProjectID: testutil.ID("relay-tenant-b"),
			Result:    json.RawMessage(`{"foreign":"result"}`),
			Error:     "foreign error",
		}}
		memory.events = []store.OutboxEvent{relayRunEvent(t, 1, project, runID, topicRunStateChanged, "failed")}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		require.Len(t, memory.webhooks, 1)
		require.Len(t, memory.notifications, 1)
		assert.NotContains(t, string(memory.webhooks[0].Payload), "foreign")
		assert.NotContains(t, string(memory.notifications[0].Payload), "foreign")
	})
}

func TestRelayRetries(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-retry-project")

	// The payload of the event is of a version this relay cannot read, so it fails
	// as a whole, for every sink.
	failing := func(t *testing.T) (*relayMemory, *Relay, *relayRecorder) {
		t.Helper()
		memory := newRelayMemory()
		memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://example.com", "run.completed")}
		memory.channels = []domain.NotificationChannel{relayChannel(project)}
		event := relayRunEvent(t, 1, project, testutil.ID("relay-retry-run"), topicRunStateChanged, "completed")
		event.Version = maxEventVersion + 1
		memory.events = []store.OutboxEvent{event}
		relay, sinks := newTestRelay(t, memory, func(c *Config) { c.MaxAttempts = 3 })
		return memory, relay, sinks
	}
	due := func(memory *relayMemory, id string) {
		outcome := memory.outcomes[id]
		past := time.Now().Add(-time.Second)
		outcome.NextAttemptAt = &past
		memory.outcomes[id] = outcome
	}

	t.Run("EVT-034 an event that fails as a whole leaves no half fan-out", func(t *testing.T) {
		t.Parallel()
		memory, relay, sinks := failing(t)
		require.NoError(t, relay.Drain(t.Context()))

		id := memory.events[0].ID
		assert.Empty(t, memory.webhooks)
		assert.Empty(t, memory.notifications)
		assert.Empty(t, memory.audits)
		assert.Empty(t, memory.owed)
		assert.Empty(t, sinks.messages)
		assert.False(t, memory.published[id])
		assert.Equal(t, 1, memory.outcomes[id].Attempts)
		assert.Equal(t, "event version: failed", memory.outcomes[id].Error)
		require.NotNil(t, memory.outcomes[id].NextAttemptAt)
		assert.True(t, memory.outcomes[id].NextAttemptAt.After(time.Now()))
	})

	t.Run("EVT-059 it succeeds on a later attempt", func(t *testing.T) {
		t.Parallel()
		memory, relay, _ := failing(t)
		require.NoError(t, relay.Drain(t.Context()))
		id := memory.events[0].ID

		memory.events[0].Version = maxEventVersion
		due(memory, id)
		require.NoError(t, relay.Drain(t.Context()))

		assert.True(t, memory.published[id])
		assert.Len(t, memory.webhooks, 1)
		assert.Len(t, memory.notifications, 1)
	})

	t.Run("EVT-061 it is marked failed at the attempt limit and left alone", func(t *testing.T) {
		t.Parallel()
		memory, relay, _ := failing(t)
		id := memory.events[0].ID
		for range 3 {
			require.NoError(t, relay.Drain(t.Context()))
			if !memory.outcomes[id].Failed {
				due(memory, id)
			}
		}
		assert.True(t, memory.outcomes[id].Failed)
		assert.Equal(t, 3, memory.outcomes[id].Attempts)
		assert.Nil(t, memory.outcomes[id].NextAttemptAt)

		batches := len(memory.batches)
		require.NoError(t, relay.Drain(t.Context()))
		assert.Len(t, memory.batches, batches)
	})

	t.Run("EVT-060 other events keep flowing past a poison one", func(t *testing.T) {
		t.Parallel()
		memory, relay, _ := failing(t)
		other := relayRunEvent(t, 2, project, testutil.ID("relay-retry-other"), topicRunStateChanged, "queued")
		memory.events = append(memory.events, other)

		require.NoError(t, relay.Drain(t.Context()))

		assert.True(t, memory.published[other.ID])
		assert.False(t, memory.published[memory.events[0].ID])
	})

	t.Run("EVT-062 last_error never repeats the cause", func(t *testing.T) {
		t.Parallel()
		memory, relay, _ := failing(t)
		memory.events[0].Version = maxEventVersion
		memory.fail["notification"] = errors.New("postgres://admin:hunter2@db.internal/strait?payload=customer-data")
		var logs bytes.Buffer
		relay.cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))

		require.NoError(t, relay.Drain(t.Context()))

		require.Len(t, memory.owed, 1)
		assert.Equal(t, "notification deliveries: failed", memory.owed[0].Error)
		assert.Contains(t, logs.String(), "does not take its rows")
		assert.NotContains(t, logs.String(), "hunter2")
		assert.NotContains(t, logs.String(), "customer-data")
		assert.Equal(t, "notification deliveries: timed out", describe(&sinkError{sink: sinkNotification, err: context.DeadlineExceeded}))
	})
}

func TestRelayAppendsAPassTogether(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-append-project")
	runs := []string{testutil.ID("relay-append-a"), testutil.ID("relay-append-b"), testutil.ID("relay-append-c")}
	newMemory := func(t *testing.T) *relayMemory {
		t.Helper()
		memory := newRelayMemory()
		memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://example.com/hook", "run.completed")}
		for i, run := range runs {
			memory.events = append(memory.events, relayRunEvent(t, i+1, project, run, topicRunStateChanged, "completed"))
		}
		return memory
	}

	t.Run("EVT-027 the entries of a pass are one append", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []int{3}, memory.appends)
		require.Len(t, memory.audits, 3)
		for i, entry := range memory.audits {
			assert.Equal(t, memory.events[i].ID, entry.ID, "entries keep the order of their events")
		}
	})

	t.Run("EVT-027 the append is the last write of the pass", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		relay, sinks := newTestRelay(t, memory)
		var announced, marked int
		memory.beforeAppend = func() {
			announced = len(sinks.messages)
			marked = len(memory.published)
		}

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, 3, announced, "the live updates go out before the append takes the chain heads")
		assert.Equal(t, 3, marked, "so does the mark of the events")
	})

	t.Run("EVT-060 EVT-239 an entry the record refuses is owed alone", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		memory.refused = runs[1]
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []int{3, 3, 1, 1, 1}, memory.appends, "one try with the other sinks, one alone, then one per event")
		require.Len(t, memory.audits, 2)
		assert.Equal(t, []string{memory.events[0].ID, memory.events[2].ID}, []string{memory.audits[0].ID, memory.audits[1].ID})
		assert.Len(t, memory.webhooks, 3, "the webhooks do not wait for the record")
		assert.Len(t, memory.published, 3)
		assert.Len(t, sinks.messages, 3, "the live updates go out once")
		require.Len(t, memory.owed, 1)
		assert.Equal(t, memory.events[1].ID, memory.owed[0].EventID)
		assert.Equal(t, "audit: failed", memory.owed[0].Error)
		assert.Equal(t, 1, memory.owed[0].Attempts, "the record took others, so the try counts")
	})

	t.Run("EVT-034 EVT-239 a delivery that fails does not take its entry out of the batch", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		memory.channels = []domain.NotificationChannel{relayChannel(project)}
		memory.fail["notification"] = errors.New("notifications unavailable")
		memory.events[2] = relayRunEvent(t, 3, project, runs[2], topicRunCreated, "queued")
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []int{3}, memory.appends)
		assert.Len(t, memory.audits, 3)
		assert.Len(t, memory.webhooks, 2)
		assert.Len(t, memory.owed, 2)
	})
}

func TestRelayWritesAPassAsSets(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-set-project")
	runA, runB, runC := testutil.ID("relay-set-a"), testutil.ID("relay-set-b"), testutil.ID("relay-set-c")
	newMemory := func(t *testing.T) *relayMemory {
		t.Helper()
		memory := newRelayMemory()
		memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://example.com/hook", "run.completed")}
		memory.channels = []domain.NotificationChannel{relayChannel(project)}
		return memory
	}

	t.Run("EVT-027 a pass reads its targets once and inserts once per table", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		for i, run := range []string{runA, runB, runC} {
			memory.events = append(memory.events, relayRunEvent(t, i+1, project, run, topicRunStateChanged, "completed"))
		}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, 1, memory.targetReads)
		assert.Len(t, memory.detailIDs, 1)
		assert.Equal(t, []int{3}, memory.webhookInserts)
		assert.Equal(t, []int{3}, memory.notificationInserts)
		assert.Equal(t, []int{3}, memory.appends)
		assert.Equal(t, 1, memory.savepoints, "one savepoint holds the writes of the pass")
	})

	t.Run("EVT-028 events that write nothing take no savepoint", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		for i, run := range []string{runA, runB, runC} {
			memory.events = append(memory.events, relayRunEvent(t, i+1, project, run, topicRunStateChanged, "running"))
		}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Zero(t, memory.savepoints)
		assert.Empty(t, memory.detailIDs, "a run nothing is sent about is not read")
		assert.Empty(t, memory.webhookInserts)
		assert.Empty(t, memory.notificationInserts)
		assert.Len(t, memory.published, 3)
	})

	t.Run("EVT-060 EVT-055 a delivery that cannot be inserted holds back its aggregate in that sink only", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		memory.poisoned = runA
		before := relayRunEvent(t, 1, project, runA, topicRunCreated, "queued")
		poison := relayRunEvent(t, 2, project, runA, topicRunStateChanged, "completed")
		behind := relayRunEvent(t, 3, project, runA, topicRunDeleted, "completed")
		other := relayRunEvent(t, 4, project, runB, topicRunStateChanged, "completed")
		memory.events = []store.OutboxEvent{before, poison, behind, other}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []string{before.ID, poison.ID, behind.ID, other.ID}, envelopeIDs(t, sinks.messages))
		assert.Len(t, memory.published, 4)
		require.Len(t, memory.owed, 1)
		assert.Equal(t, poison.ID, memory.owed[0].EventID)
		assert.Equal(t, "webhook deliveries: failed", memory.owed[0].Error)
		assert.Equal(t, 1, memory.owed[0].Attempts)
		require.Len(t, memory.webhooks, 1)
		assert.Equal(t, runB, memory.webhooks[0].RunID)
		assert.Len(t, memory.notifications, 2)
		assert.Len(t, memory.audits, 4)
		assert.Equal(t, []int{2, 2, 1, 1}, memory.webhookInserts, "with the other sinks, alone, then one event at a time")
	})

	t.Run("EVT-060 a delivery that cannot be built holds back its aggregate only", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		memory.details = map[string]store.OutboxRunDetail{runA: {ProjectID: project, Result: json.RawMessage(`{`)}}
		poison := relayRunEvent(t, 1, project, runA, topicRunStateChanged, "completed")
		behind := relayRunEvent(t, 2, project, runA, topicRunDeleted, "completed")
		other := relayRunEvent(t, 3, project, runB, topicRunStateChanged, "completed")
		memory.events = []store.OutboxEvent{poison, behind, other}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []string{other.ID}, slices.Collect(maps.Keys(memory.published)))
		assert.Equal(t, "webhook deliveries: failed", memory.outcomes[poison.ID].Error)
		assert.Zero(t, memory.outcomes[behind.ID].Attempts)
		assert.Len(t, memory.webhooks, 1)
		assert.Len(t, memory.audits, 1)
	})

	t.Run("EVT-027 a result is read only for a run a subscription is told about", func(t *testing.T) {
		t.Parallel()
		memory := newMemory(t)
		memory.details = map[string]store.OutboxRunDetail{
			runA: {ProjectID: project, Result: json.RawMessage(`{"n":1}`)},
			runB: {ProjectID: project, Result: json.RawMessage(`{"n":2}`), Error: "boom"},
		}
		memory.events = []store.OutboxEvent{
			relayRunEvent(t, 1, project, runA, topicRunStateChanged, "completed"),
			relayRunEvent(t, 2, project, runB, topicRunStateChanged, "failed"),
		}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		require.Len(t, memory.detailIDs, 1)
		assert.ElementsMatch(t, []string{runA, runB}, memory.detailIDs[0], "channels hear of both")
		assert.Equal(t, []string{runA}, memory.resultIDs[0])
		require.Len(t, memory.webhooks, 1)
		assert.Contains(t, string(memory.webhooks[0].Payload), `"result":{"n":1}`)
	})
}

// A receiver may store or hash what it is sent, and the Record hashes an entry's
// details, so the bytes are part of the contract.
func TestRelayPayloadBytes(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-bytes-project")
	runID := testutil.ID("relay-bytes-run")
	job := testutil.ID("relay-job")

	for name, detail := range map[string]store.OutboxRunDetail{
		"EVT-027 EVT-182 with a result and an error": {ProjectID: project, Result: json.RawMessage(`{"b":1,"a":"<>"}`), Error: "a<b"},
		"EVT-027 EVT-182 with neither":               {ProjectID: project},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			memory := newRelayMemory()
			memory.subscriptions = []domain.WebhookSubscription{relaySubscription(project, "https://example.com", "*")}
			memory.channels = []domain.NotificationChannel{relayChannel(project)}
			memory.details = map[string]store.OutboxRunDetail{runID: detail}
			event := relayRunEvent(t, 1, project, runID, topicRunStateChanged, "completed")
			memory.events = []store.OutboxEvent{event}
			relay, _ := newTestRelay(t, memory)

			require.NoError(t, relay.Drain(t.Context()))

			encoded := func(fields map[string]any) string {
				out, err := json.Marshal(fields)
				require.NoError(t, err)
				return string(out)
			}
			require.Len(t, memory.webhooks, 1)
			require.Len(t, memory.notifications, 1)
			require.Len(t, memory.audits, 1)
			assert.Equal(t, encoded(map[string]any{
				"type": "run.completed", "run_id": runID, "job_id": job, "project_id": project, "status": "completed",
				"attempt": 1, "result": detail.Result, "error": detail.Error, "timestamp": event.CreatedAt.UTC(),
				"event_id": domain.PublicEventID(event.ID), "seq": 1, "version": 1,
			}), string(memory.webhooks[0].Payload))
			assert.Equal(t, encoded(map[string]any{
				"event_type": "run.completed", "run_id": runID, "job_id": job, "project_id": project,
				"status": "completed", "attempt": 1, "error": detail.Error, "timestamp": event.CreatedAt.UTC(),
			}), string(memory.notifications[0].Payload))
			assert.Equal(t, encoded(map[string]any{
				"schema_version": runAuditSchema, "event_id": event.ID, "run_id": runID, "job_id": job,
				"project_id": project, "status": "completed", "attempt": 1, "change": "state_changed",
				"changed_at": event.CreatedAt.UTC(),
			}), string(memory.audits[0].Details))
		})
	}
}

func TestRelayBackoff(t *testing.T) {
	t.Parallel()
	t.Run("EVT-059 doubles from one second up to the cap", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, time.Second, backoff(0))
		assert.Equal(t, time.Second, backoff(1))
		assert.Equal(t, 4*time.Second, backoff(3))
		assert.Equal(t, maxBackoff, backoff(10))
		assert.Equal(t, maxBackoff, backoff(1000))
	})
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestRelayBatches(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-batch-project")

	for name, tc := range map[string]struct {
		rows int
		want []int
	}{
		"EVT-020 nothing pending":           {rows: 0, want: nil},
		"EVT-021 499 rows":                  {rows: 499, want: []int{499}},
		"EVT-021 500 rows":                  {rows: 500, want: []int{500}},
		"EVT-021 501 rows":                  {rows: 501, want: []int{500, 1}},
		"EVT-022 a burst drains in batches": {rows: 1100, want: []int{500, 500, 100}},
	} {
		t.Run(name, func(t *testing.T) {
			memory := newRelayMemory()
			for i := range tc.rows {
				memory.events = append(memory.events,
					relayRunEvent(t, i, project, testutil.ID("relay-batch-"+strconv.Itoa(i)), topicRunStateChanged, "queued"))
			}
			relay, sinks := newTestRelay(t, memory)

			require.NoError(t, relay.Drain(context.Background()))

			assert.Equal(t, tc.want, memory.batches)
			assert.Len(t, sinks.messages, tc.rows)
		})
	}
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestRelayLoopsAfterWork(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-loop-project")
	event := func(i int, run string) store.OutboxEvent {
		return relayRunEvent(t, i, project, testutil.ID(run), topicRunStateChanged, "queued")
	}

	t.Run("EVT-016 an event committed during a pass is published without waiting", func(t *testing.T) {
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{event(1, "relay-loop-first")}
		memory.arriving = []store.OutboxEvent{event(2, "relay-loop-second")}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		assert.Equal(t, []int{1, 1}, memory.batches)
		assert.Len(t, sinks.messages, 2)
	})

	t.Run("EVT-055 an event that is backing off does not keep the relay looping", func(t *testing.T) {
		memory := newRelayMemory()
		held := relayRunEvent(t, 1, project, testutil.ID("relay-loop-held"), topicRunCreated, "queued")
		held.Version = maxEventVersion + 1
		memory.events = []store.OutboxEvent{held, event(2, "relay-loop-held")}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		assert.Equal(t, []int{2}, memory.batches)
	})
}

func TestRelayPollInterval(t *testing.T) {
	t.Parallel()
	cfg := Config{Store: newRelayMemory(), Dial: func(context.Context) (Listener, error) { return nil, errors.New("unused") }}

	t.Run("EVT-017 an idle relay polls every 250 ms and exports every 2 s", func(t *testing.T) {
		t.Parallel()
		relay, err := NewRelay(cfg)
		require.NoError(t, err)

		assert.Equal(t, 250*time.Millisecond, relay.cfg.PollInterval)
		assert.Equal(t, 2*time.Second, relay.cfg.ExportInterval)
	})
}

func TestRelayPassSpacingDefaults(t *testing.T) {
	t.Parallel()
	dial := func(context.Context) (Listener, error) { return nil, errors.New("unused") }

	for name, tc := range map[string]struct {
		set  time.Duration
		want time.Duration
	}{
		"EVT-016 unset spaces the passes of a busy relay by 35 ms": {set: 0, want: 35 * time.Millisecond},
		"EVT-016 a value is kept":                                  {set: 5 * time.Millisecond, want: 5 * time.Millisecond},
		"EVT-016 a negative value turns the spacing off":           {set: -time.Second, want: 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			relay, err := NewRelay(Config{Store: newRelayMemory(), Dial: dial, PassSpacing: tc.set})
			require.NoError(t, err)

			assert.Equal(t, tc.want, relay.cfg.PassSpacing)
		})
	}
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestRelayOrder(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-order-project")

	t.Run("EVT-057 live updates follow seq order", func(t *testing.T) {
		memory := newRelayMemory()
		states := []string{"queued", "running", "completed"}
		want := make([]string, 0, len(states))
		for i, state := range states {
			event := relayRunEvent(t, i, project, testutil.ID("relay-order-run"), topicRunStateChanged, state)
			memory.events = append(memory.events, event)
			want = append(want, event.ID)
		}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		assert.Equal(t, want, envelopeIDs(t, sinks.messages))
	})

	t.Run("EVT-055 a backing-off event holds back its aggregate only", func(t *testing.T) {
		memory := newRelayMemory()
		first := relayRunEvent(t, 1, project, testutil.ID("relay-held"), topicRunCreated, "queued")
		first.Version = maxEventVersion + 1
		later := relayRunEvent(t, 2, project, testutil.ID("relay-held"), topicRunStateChanged, "running")
		other := relayRunEvent(t, 3, project, testutil.ID("relay-free"), topicRunStateChanged, "running")
		memory.events = []store.OutboxEvent{first, later, other}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))
		require.NoError(t, relay.Drain(context.Background()))

		assert.Equal(t, []string{other.ID}, envelopeIDs(t, sinks.messages))
		assert.False(t, memory.published[later.ID])
		assert.Zero(t, memory.outcomes[later.ID].Attempts)
	})

	t.Run("O3 EVT-056 a live update names its aggregate and sequence", func(t *testing.T) {
		memory := newRelayMemory()
		run := testutil.ID("relay-sequenced")
		memory.events = []store.OutboxEvent{relayRunEvent(t, 7, project, run, topicRunStateChanged, "running")}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		require.Len(t, sinks.messages, 1)
		var envelope realtimeEnvelope
		require.NoError(t, json.Unmarshal(sinks.messages[0].Data, &envelope))
		assert.Equal(t, int64(7), envelope.Seq)
		assert.Equal(t, publicid.Encode(domain.IDPrefixRun, run), envelope.AggregateID)
	})

	t.Run("EVT-209 a repeated publication keeps the event id", func(t *testing.T) {
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{relayRunEvent(t, 1, project, testutil.ID("relay-repeat"), topicRunStateChanged, "running")}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))
		// A pass whose commit was lost runs again.
		delete(memory.published, memory.events[0].ID)
		require.NoError(t, relay.Drain(context.Background()))

		ids := envelopeIDs(t, sinks.messages)
		assert.Equal(t, []string{memory.events[0].ID, memory.events[0].ID}, ids)
	})
}

func FuzzRelayOrderAcrossAggregates_EVT053(f *testing.F) {
	f.Add([]byte{0, 1, 0, 1, 2}, uint8(2))
	f.Add([]byte{3, 3, 3}, uint8(1))

	f.Fuzz(func(t *testing.T, aggregates []byte, batch uint8) {
		if len(aggregates) > 64 {
			aggregates = aggregates[:64]
		}
		memory := newRelayMemory()
		want := map[string][]string{}
		project := testutil.ID("relay-fuzz-project")
		for i, aggregate := range aggregates {
			run := testutil.ID("relay-fuzz-" + strconv.Itoa(int(aggregate%5)))
			event := relayRunEvent(t, i, project, run, topicRunStateChanged, "queued")
			memory.events = append(memory.events, event)
			want[run] = append(want[run], event.ID)
		}
		relay, sinks := newTestRelay(t, memory, func(c *Config) { c.BatchSize = int(batch%7) + 1 })

		require.NoError(t, relay.Drain(context.Background()))

		got := map[string][]string{}
		for i, id := range envelopeIDs(t, sinks.messages) {
			var envelope struct {
				Record runPayload `json:"record"`
			}
			require.NoError(t, json.Unmarshal(sinks.messages[i].Data, &envelope))
			run := publicid.UUID(envelope.Record.RunID)
			got[run] = append(got[run], id)
		}
		assert.Equal(t, want, got, "EVT-053 each aggregate keeps its own order")
	})
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestRelayCacheInvalidation(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-cache-project")
	cacheEvent := func(aggregate, payload string) store.OutboxEvent {
		return store.OutboxEvent{
			ID: uuid.Must(uuid.NewV7()).String(), ProjectID: project, Topic: cacheTopicPrefix + aggregate,
			AggregateType: aggregate, AggregateID: "x", Payload: json.RawMessage(payload), CreatedAt: time.Now(),
		}
	}

	t.Run("EVT-035 a cache event reaches the invalidation bus", func(t *testing.T) {
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{
			cacheEvent("api_key", `{"key_hash":"abc","version":3}`),
			cacheEvent("member_permission", `{"project_id":"p","user_id":"u"}`),
		}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		assert.Equal(t, []string{"authn_keys/abc", "permission/p\x00u"}, sinks.invalidations)
		assert.Empty(t, sinks.messages)
	})

	t.Run("PROJ-014 a change of a project's state reaches the invalidation bus", func(t *testing.T) {
		memory := newRelayMemory()
		for _, topic := range []string{"project.suspended", "project.resumed", "project.deleted", "project.revived", "project.updated"} {
			memory.events = append(memory.events, store.OutboxEvent{
				ID: uuid.Must(uuid.NewV7()).String(), ProjectID: project, Topic: topic,
				AggregateType: "project", AggregateID: project, Payload: json.RawMessage(`{}`), CreatedAt: time.Now(),
			})
		}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		want := "project_state/" + project
		assert.Equal(t, []string{want, want, want, want}, sinks.invalidations)
	})

	t.Run("EVT-036 a row with no addressable key is skipped", func(t *testing.T) {
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{
			cacheEvent("api_key", `{}`),
			cacheEvent("member_permission", `{"project_id":"p"}`),
			cacheEvent("job_dependency", `{}`),
			cacheEvent("unknown", `{"id":"1"}`),
			cacheEvent("job", `[`),
		}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		assert.Empty(t, sinks.invalidations)
		assert.Len(t, memory.published, 5)
	})
}

func TestRelayBacklogAlert(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		age   time.Duration
		alert bool
	}{
		"EVT-063 under the alert age": {age: lagAlertAfter, alert: false},
		"EVT-063 over the alert age":  {age: lagAlertAfter + time.Second, alert: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			memory := newRelayMemory()
			memory.backlog = store.OutboxBacklog{Pending: 1, OldestAge: tc.age}
			var logs bytes.Buffer
			relay, _ := newTestRelay(t, memory, func(c *Config) { c.Logger = slog.New(slog.NewTextHandler(&logs, nil)) })

			relay.checkBacklog(context.Background())

			assert.Equal(t, tc.alert, bytes.Contains(logs.Bytes(), []byte("outbox relay is behind")))
		})
	}
}

func TestRelayExportLagAlert(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		age   time.Duration
		alert bool
	}{
		"DUR-071 under the alert age": {age: exportLagAlertAfter, alert: false},
		"DUR-071 over the alert age":  {age: exportLagAlertAfter + time.Second, alert: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			memory := newRelayMemory()
			memory.backlog = store.OutboxBacklog{OldestUnexportedAge: tc.age}
			var logs bytes.Buffer
			relay, _ := newTestRelay(t, memory, func(c *Config) { c.Logger = slog.New(slog.NewTextHandler(&logs, nil)) })

			relay.checkBacklog(context.Background())

			assert.Equal(t, tc.alert, bytes.Contains(logs.Bytes(), []byte("analytics export is behind")))
			assert.NotContains(t, logs.String(), "outbox relay is behind")
		})
	}
}

// The rows on each side of these windows are tested in store.TestOutboxRetention.
func TestRelayPruneWindows(t *testing.T) {
	t.Parallel()
	memory := newRelayMemory()
	relay, _ := newTestRelay(t, memory)

	relay.maintain(context.Background())

	assert.WithinDuration(t, time.Now().Add(-24*time.Hour), memory.doneBefore, time.Minute, "EVT-066 finished rows")
	assert.WithinDuration(t, time.Now().Add(-14*24*time.Hour), memory.failedBefore, time.Minute, "EVT-068 failed rows")
}

// relayAnalytics refuses the run ids in refuse.
type relayAnalytics struct {
	healthy bool
	refuse  []string
	rows    []clickhouse.RunAnalyticsRecord
	// onInsert runs while an insert is in progress.
	onInsert func()
}

func (a *relayAnalytics) Insert(_ context.Context, _ clickhouse.Batch, records []any) error {
	if a.onInsert != nil {
		a.onInsert()
	}
	if !a.healthy {
		return errors.New("unreachable")
	}
	rows := make([]clickhouse.RunAnalyticsRecord, 0, len(records))
	for _, record := range records {
		row, ok := record.(clickhouse.RunAnalyticsRecord)
		if !ok || slices.Contains(a.refuse, row.RunID) {
			return clickhouse.ErrRefused
		}
		rows = append(rows, row)
	}
	a.rows = append(a.rows, rows...)
	return nil
}

//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestRelayAnalyticsExport(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-export-project")
	good, bad := testutil.ID("relay-export-good"), testutil.ID("relay-export-bad")

	setup := func(t *testing.T, analytics *relayAnalytics) (*relayMemory, *Relay) {
		t.Helper()
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{
			relayRunEvent(t, 1, project, good, topicRunStateChanged, "completed"),
			relayRunEvent(t, 2, project, bad, topicRunStateChanged, "failed"),
		}
		relay, _ := newTestRelay(t, memory, func(c *Config) { c.Analytics = analytics })
		require.NoError(t, relay.Drain(context.Background()))
		return memory, relay
	}

	t.Run("O2 EVT-047 a relay replaced during the insert marks nothing", func(t *testing.T) {
		analytics := &relayAnalytics{healthy: true, refuse: []string{bad}}
		memory, relay := setup(t, analytics)
		analytics.onInsert = func() { memory.replaced = true }

		require.ErrorIs(t, relay.ExportPending(context.Background()), errFenced)
		assert.Empty(t, memory.exported)
		assert.Empty(t, memory.dead)
	})

	t.Run("O2 EVT-047 a replaced relay inserts nothing", func(t *testing.T) {
		analytics := &relayAnalytics{healthy: true}
		memory, relay := setup(t, analytics)
		memory.replaced = true

		require.ErrorIs(t, relay.ExportPending(context.Background()), errFenced)
		assert.Empty(t, analytics.rows)
		assert.Empty(t, memory.exported)
	})

	t.Run("EVT-027 an unreachable store delays only the export", func(t *testing.T) {
		memory, relay := setup(t, &relayAnalytics{})
		require.Error(t, relay.ExportPending(context.Background()))
		assert.Len(t, memory.published, 2)
		assert.Empty(t, memory.exported)
		assert.Empty(t, memory.dead)
	})

	t.Run("EVT-060 a refused row is set aside and the rest are exported", func(t *testing.T) {
		analytics := &relayAnalytics{healthy: true, refuse: []string{bad}}
		memory, relay := setup(t, analytics)
		require.NoError(t, relay.ExportPending(context.Background()))
		require.Len(t, analytics.rows, 1)
		assert.Equal(t, good, analytics.rows[0].RunID)
		require.Len(t, memory.dead, 1)
		assert.Equal(t, memory.events[1].ID, memory.dead[0].ID)
		assert.Len(t, memory.exported, 2)
	})
}

// A leader that is draining a backlog does not wait on its session, so it keeps
// the session between batches and stops once the session, with the leader lock,
// is gone.
//
//nolint:paralleltest,tparallel // the subtests share one fixture and run in order
func TestRelayKeepsItsSessionDuringABacklog(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-keepalive-project")
	backlog := func(t *testing.T) (*relayMemory, *Relay) {
		t.Helper()
		memory := newRelayMemory()
		for seq := range 5 {
			memory.events = append(memory.events, relayRunEvent(t, seq+1, project, testutil.ID("relay-keepalive-run"), topicRunStateChanged, "running"))
		}
		relay, _ := newTestRelay(t, memory, func(c *Config) { c.BatchSize = 2 })
		return memory, relay
	}

	t.Run("EVT-047 the session is kept before each further pass", func(t *testing.T) {
		memory, relay := backlog(t)
		kept := 0

		require.NoError(t, relay.drain(context.Background(), 1, func(context.Context) error {
			kept++
			return nil
		}, true))

		assert.Equal(t, 3, kept, "the last pass is the one that finds nothing")
		assert.Equal(t, []int{2, 2, 1}, memory.batches)
	})

	t.Run("EVT-047 a lost session stops the drain", func(t *testing.T) {
		memory, relay := backlog(t)
		lost := errors.New("session gone")

		err := relay.drain(context.Background(), 1, func(context.Context) error { return lost }, true)

		require.ErrorIs(t, err, lost)
		assert.Equal(t, []int{2}, memory.batches)
	})

	t.Run("EVT-016 a leader's drain ends on the first pass that read less than a batch", func(t *testing.T) {
		memory, relay := backlog(t)
		kept := 0

		require.NoError(t, relay.drain(context.Background(), 1, func(context.Context) error {
			kept++
			return nil
		}, false))

		assert.Equal(t, 2, kept, "the pass that read one event of two is the last")
		assert.Equal(t, []int{2, 2, 1}, memory.batches, "no pass is made only to find the end")
		assert.Len(t, memory.published, 5)
	})

	t.Run("EVT-016 a leader's drain goes on while a pass read a whole batch", func(t *testing.T) {
		memory := newRelayMemory()
		for seq := range 4 {
			memory.events = append(memory.events, relayRunEvent(t, seq+1, testutil.ID("relay-keepalive-project"), testutil.ID("relay-keepalive-run"), topicRunStateChanged, "running"))
		}
		relay, _ := newTestRelay(t, memory, func(c *Config) { c.BatchSize = 2 })

		passes := 0
		require.NoError(t, relay.drain(context.Background(), 1, func(context.Context) error {
			passes++
			return nil
		}, false))

		assert.Equal(t, []int{2, 2}, memory.batches)
		assert.Equal(t, 2, passes, "a full batch may have more behind it, so the drain reads again and finds the end")
	})
}

func TestRelayWebhookSubscriptionMatching(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-match-project")
	subscription := func(label string, active bool, types ...string) domain.WebhookSubscription {
		sub := relaySubscription(project, "https://example.com/"+label, types...)
		sub.ID, sub.Active = testutil.ID("relay-match-"+label), active
		return sub
	}

	t.Run("EVT-032 EVT-033 every active subscription that asks for the type gets its own delivery", func(t *testing.T) {
		t.Parallel()
		exact := subscription("exact", true, domain.WebhookEventRunCompleted)
		wildcard := subscription("wildcard", true, "*")
		memory := newRelayMemory()
		memory.subscriptions = []domain.WebhookSubscription{
			exact, wildcard,
			subscription("mismatch", true, domain.WebhookEventRunFailed),
			subscription("inactive", false, domain.WebhookEventRunCompleted),
		}
		memory.events = []store.OutboxEvent{
			relayRunEvent(t, 1, project, testutil.ID("relay-match-run"), topicRunStateChanged, "completed"),
		}
		relay, _ := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(context.Background()))

		subscribed := make([]string, 0, len(memory.webhooks))
		for _, delivery := range memory.webhooks {
			subscribed = append(subscribed, delivery.SubscriptionID)
		}
		assert.ElementsMatch(t, []string{exact.ID, wildcard.ID}, subscribed)
	})
}

func TestRelayWebhookEventType(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		types []string
		state domain.RunStateName
		want  string
	}{
		"its own state":                        {types: []string{"run.running"}, state: domain.RunStateRunning, want: "run.running"},
		"another state":                        {types: []string{"run.completed"}, state: domain.RunStateRunning},
		"dead letter sent as failed":           {types: []string{"run.failed"}, state: domain.RunStateDeadLetter, want: "run.failed"},
		"dead letter by name":                  {types: []string{"run.dead_letter"}, state: domain.RunStateDeadLetter, want: "run.dead_letter"},
		"both names get one delivery":          {types: []string{"run.dead_letter", "run.failed"}, state: domain.RunStateDeadLetter, want: "run.failed"},
		"expired sent as canceled":             {types: []string{"run.canceled"}, state: domain.RunStateExpired, want: "run.canceled"},
		"expired by name":                      {types: []string{"run.expired"}, state: domain.RunStateExpired, want: "run.expired"},
		"a wildcard follows the executor":      {types: []string{"*"}, state: domain.RunStateDeadLetter, want: "run.failed"},
		"timed out is not sent as failed":      {types: []string{"run.failed"}, state: domain.RunStateTimedOut},
		"the old pipeline names match nothing": {types: []string{"pipeline.failed"}, state: domain.RunStateFailed},
	} {
		t.Run("EVT-027 "+name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, subscribedType(tc.types, tc.state))
		})
	}
}

// relayEndedSession leads and listens, and is gone before it can take the fence.
type relayEndedSession struct {
	Listener

	err error
}

func (relayEndedSession) TryLead(context.Context) (bool, error) { return true, nil }
func (relayEndedSession) Listen(context.Context) error          { return nil }
func (relayEndedSession) Close(context.Context) error           { return nil }

func (s relayEndedSession) TakeFence(context.Context, store.SystemScope) (int64, error) {
	return 0, s.err
}

func TestRelayTakesTheFenceThroughItsSession(t *testing.T) {
	t.Parallel()

	t.Run("O1 EVT-047 a leader whose session ended raises no fence", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		session := relayEndedSession{err: errors.New("session ended")}
		relay, _ := newTestRelay(t, memory, func(c *Config) {
			c.Dial = func(context.Context) (Listener, error) { return session, nil }
		})

		require.ErrorIs(t, relay.session(t.Context()), session.err)
		assert.Zero(t, memory.fencesRaised)
	})
}

// A missing or backwards time is a zero duration, not a huge unsigned one.
func TestRelayAnalyticsRecordTimes(t *testing.T) {
	t.Parallel()
	created := time.Date(2026, 6, 7, 12, 0, 0, 0, time.UTC)
	at := func(d time.Duration) *time.Time {
		t := created.Add(d)
		return &t
	}
	for name, tc := range map[string]struct {
		started, finished   *time.Time
		wait, duration      uint64
		withoutCreationTime bool
	}{
		"both times":              {started: at(2 * time.Second), finished: at(5 * time.Second), wait: 2000, duration: 3000},
		"never started":           {finished: at(time.Second)},
		"not finished":            {started: at(time.Second), wait: 1000},
		"finished before started": {started: at(2 * time.Second), finished: at(time.Second), wait: 2000},
		"started before created":  {started: at(-time.Second), finished: at(time.Second), duration: 2000},
		"the run is gone":         {started: at(time.Second), finished: at(2 * time.Second), duration: 1000, withoutCreationTime: true},
	} {
		t.Run("EVT-217 "+name, func(t *testing.T) {
			t.Parallel()
			detail := store.OutboxRunDetail{CreatedAt: created}
			if tc.withoutCreationTime {
				detail.CreatedAt = time.Time{}
			}
			record := analyticsRecord(store.OutboxEvent{CreatedAt: created}, runPayload{StartedAt: tc.started, FinishedAt: tc.finished}, detail)
			assert.Equal(t, tc.wait, record.QueueWaitMs)
			assert.Equal(t, tc.duration, record.DurationMs)
			assert.False(t, record.CreatedAt.IsZero())
		})
	}
}

// EVT-218: an exported event is marked, so a later export pass, such as the one
// a successor runs, does not write its rows again.
func TestRelayExportsATerminalEventOnce(t *testing.T) {
	t.Parallel()
	t.Run("EVT-218 a second export pass writes no second row", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		project := testutil.ID("relay-export-once-project")
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{
			relayRunEvent(t, 1, project, testutil.ID("relay-export-once-run"), topicRunStateChanged, "completed"),
		}
		analytics := &relayAnalytics{healthy: true}
		relay, _ := newTestRelay(t, memory, func(c *Config) { c.Analytics = analytics })
		require.NoError(t, relay.Drain(ctx))

		require.NoError(t, relay.ExportPending(ctx))
		require.Len(t, analytics.rows, 1)
		// The same event is published and delivered to the export again.
		require.NoError(t, relay.Drain(ctx))
		require.NoError(t, relay.ExportPending(ctx))

		assert.Len(t, analytics.rows, 1)
	})
}
