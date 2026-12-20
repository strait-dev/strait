package events

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/store"
)

// A pass first builds, in memory, every row its events call for, from reads that
// each cover all of them: where they may deliver to, and the parts of their runs
// and event waits the events do not carry. Only then does it write.

// batchEvent is one event of a pass: decoded once for every sink, then given the
// rows it calls for.
type batchEvent struct {
	event store.OutboxEvent
	// run is nil for an event that is not about a run. Its project is the
	// event's, never one read from the payload.
	run *runPayload
	// pipeline is set for a pipeline run entering a state.
	pipeline *pipelineRunPayload
	// approval is set for an approval that was asked for, escalated or ended.
	approval *approvalNews
	// stage is set for a pipeline step reaching a state its definition can ask to tell.
	stage *pipelineStepPayload
	// waitID is set for an event wait being created.
	waitID string
	// held is set for a workflow run the hold policy paused.
	held *versionHeldPayload
	// cleanup is set for a cleanup run that ended and left a cleanup undone.
	cleanup *cleanupFailedPayload
	// insight is set for what the Insights module found out.
	insight *insightNews
	// buffered is set for a job trigger that waits for its run.
	buffered *triggerBufferedPayload
	// facts is what was read about the run of a run.* webhook.
	facts RunFacts
	// stale is set for an event that makes a cached value stale.
	stale *staleEntry

	// hooks and channels are the targets the event is to be delivered to, and
	// drained reports that the project's log drains are to get the run.
	hooks    []hookMatch
	channels []store.OutboxChannelTarget
	drained  bool

	webhooks      []store.OutboxWebhookDelivery
	notifications []domain.NotificationDelivery
	entry         *domain.AuditEvent
	// sample is set for a run that finished.
	sample   *store.JobRunSample
	drainRun *store.OutboxLogDrainRun
	// runError is the run's error, when its stream is told it.
	runError string
	// err is why the rows could not be built.
	err error
}

// hookMatch is a subscription and the event type it gets the run's new state as.
type hookMatch struct {
	target    store.OutboxWebhookTarget
	eventType string
}

// maxEventVersion is the newest payload shape the decoders read. Raise it with the decoder, one release before any
// writer sets the new version: a relay of the release before may still lead while a writer of the new one runs.
const maxEventVersion = 1

// readEvent decodes an event for a pass. One of a shape this relay does not know fails like an event whose rows
// cannot be built: it is tried again, perhaps by a newer relay, and holds back its own aggregate only.
func readEvent(event store.OutboxEvent) *batchEvent {
	if event.Version > maxEventVersion {
		return &batchEvent{event: event, err: &sinkError{
			sink: sinkVersion, err: fmt.Errorf("payload version %d is newer than %d", event.Version, maxEventVersion),
		}}
	}
	return decodeEvent(event)
}

func decodeEvent(event store.OutboxEvent) *batchEvent {
	e := &batchEvent{event: event, stale: invalidation(event)}
	switch event.Topic {
	case topicRunCreated, topicRunStateChanged, topicRunDeleted:
		if run, ok := decodeRun(event); ok {
			run.ProjectID = event.ProjectID
			e.run = &run
		}
	case topicPipelineRunCreated, topicPipelineRunStateChanged, topicPipelineRunUndoChanged:
		if run, ok := decodePipelineRun(event); ok {
			e.pipeline = &run
		}
	case store.TopicApprovalCreated, store.TopicApprovalStateChanged, store.TopicApprovalEscalated:
		if news, ok := decodeApprovalNews(event); ok {
			e.approval = &news
		}
	case store.TopicTriggerBuffered:
		if trigger, ok := decodeTriggerBuffered(event); ok {
			e.buffered = &trigger
		}
	case store.TopicSLOBudgetWarning, store.TopicJobAnomaly:
		if news, ok := decodeInsight(event); ok {
			e.insight = &news
		}
	default:
		e.decodeStepEvent()
	}
	return e
}

// decodeStepEvent decodes the events that one step of a run writes: a pipeline step that changed state, an event
// wait that opened, a workflow run held at a code version that is gone, and a cleanup run that failed.
func (e *batchEvent) decodeStepEvent() {
	switch e.event.Topic {
	case topicStepRunStateChanged:
		if step, ok := decodeStage(e.event); ok {
			e.stage = &step
		}
	case topicEventWaitCreated:
		if id, ok := decodeNewWait(e.event); ok {
			e.waitID = id
		}
	case store.TopicWorkflowRunVersionHeld:
		if held, ok := decodeVersionHeld(e.event); ok {
			e.held = &held
		}
	case store.TopicCleanupFailed:
		if cleanup, ok := decodeCleanupFailed(e.event); ok {
			e.cleanup = &cleanup
		}
	}
}

func (e *batchEvent) aggregate() aggregateKey {
	return aggregateKey{projectID: e.event.ProjectID, kind: e.event.AggregateType, id: e.event.AggregateID}
}

// fansOut reports whether the event is one the delivery sinks and the Record are
// told about: a run event of a project.
func (e *batchEvent) fansOut() bool {
	return e.run != nil && e.event.ProjectID != nilUUID
}

// finished reports whether the event is a run reaching a final state.
func (e *batchEvent) finished() bool {
	return e.run != nil && finished(e.event, *e.run)
}

// mayDeliver reports whether a subscription, a channel or a log drain could ask
// for the event.
func (e *batchEvent) mayDeliver() bool {
	if e.approval != nil || e.stage != nil || e.held != nil || e.cleanup != nil || e.insight != nil {
		return true
	}
	if e.pipeline != nil {
		return e.pipeline.announced()
	}
	if !e.fansOut() || e.event.Topic == topicRunDeleted {
		return false
	}
	_, known := runState(e.run.State)
	return known
}

// admit decodes the batch and sets aside for the next pass what would take the
// log drain past its bound, with everything behind it in the same aggregate. One
// event can announce a whole batch of entries, so what a pass hands the drain is
// bounded by entries and not by events.
func (r *Relay) admit(batch []store.OutboxEvent) (admitted []*batchEvent, announced []store.RecordRange) {
	admitted = make([]*batchEvent, 0, len(batch))
	waiting := make(map[aggregateKey]bool)
	var forwarded int64
	for i := range batch {
		e := readEvent(batch[i])
		if waiting[e.aggregate()] {
			continue
		}
		if appended, ok := r.announces(batch[i]); ok && e.err == nil {
			size := appended.LastSeq - appended.FirstSeq + 1
			if forwarded > 0 && forwarded+size > int64(r.cfg.BatchSize) {
				waiting[e.aggregate()] = true
				continue
			}
			forwarded += size
			announced = append(announced, appended)
		}
		admitted = append(admitted, e)
	}
	return admitted, announced
}

// plan builds the rows of the events. It leaves out the events behind one whose
// rows cannot be built, in the same aggregate.
func (r *Relay) plan(ctx context.Context, tx Store, events []*batchEvent) ([]*batchEvent, error) {
	if err := matchTargets(ctx, tx, events); err != nil {
		return nil, err
	}
	if err := filterByRun(ctx, tx, events); err != nil {
		return nil, err
	}
	details, err := listRunDetails(ctx, tx, events)
	if err != nil {
		return nil, err
	}
	stages, err := listStages(ctx, tx, events)
	if err != nil {
		return nil, err
	}
	waits, err := listWaits(ctx, tx, createdWaits(events))
	if err != nil {
		return nil, err
	}
	due := time.Now()
	held := make(map[aggregateKey]bool)
	return slices.DeleteFunc(events, func(e *batchEvent) bool {
		if held[e.aggregate()] {
			return true
		}
		if e.err == nil {
			e.err = r.buildRows(e, details, stages, waits, due)
		}
		if e.err != nil {
			held[e.aggregate()] = true
			return false
		}
		e.sample = jobRunSample(e)
		return false
	}), nil
}

// buildRows builds the rows of one event from what was read for the pass.
func (r *Relay) buildRows(
	e *batchEvent, details map[string]store.OutboxRunDetail, stages map[string]store.OutboxStepStage, waits map[string]store.OutboxEventWait, due time.Time,
) error {
	switch {
	case e.fansOut():
		detail := runDetail(details, e.event.ProjectID, e.run.RunID)
		if reportsError(*e.run) {
			e.runError = detail.Error
		}
		return r.build(e, detail, due)
	case e.pipeline != nil:
		return r.buildPipeline(e, runDetail(details, e.event.ProjectID, e.pipeline.PipelineRunID), due)
	case e.approval != nil:
		return r.buildApproval(e, due)
	case e.stage != nil:
		return r.buildStage(e, stages[e.stage.StepRunID], due)
	case e.waitID != "":
		return r.buildWait(e, waits[e.waitID], due)
	case e.held != nil:
		return r.buildVersionHeld(e, due)
	case e.cleanup != nil:
		return r.buildCleanupFailed(e, due)
	case e.insight != nil:
		return r.buildInsight(e, due)
	case e.buffered != nil:
		return buildTriggerBuffered(e)
	default:
		return nil
	}
}

// matchTargets reads, once for the pass, the delivery targets of the projects
// whose events may have one, and gives each event those that ask for it.
func matchTargets(ctx context.Context, tx Store, events []*batchEvent) error {
	var projects []string
	for _, e := range events {
		if e.mayDeliver() {
			projects = append(projects, e.event.ProjectID)
		}
	}
	if len(projects) == 0 {
		return nil
	}
	slices.Sort(projects)
	targets, err := tx.ListOutboxSinkTargets(ctx, relayScope, slices.Compact(projects))
	if err != nil {
		return fmt.Errorf("load delivery targets: %w", err)
	}
	hooks := lo.GroupBy(targets.Webhooks, func(t store.OutboxWebhookTarget) string { return t.ProjectID })
	channels := lo.GroupBy(targets.Channels, func(t store.OutboxChannelTarget) string { return t.ProjectID })
	drained := lo.Keyify(targets.LogDrainProjects)
	for _, e := range events {
		if e.mayDeliver() {
			project := e.event.ProjectID
			_, logDrained := drained[project]
			e.matchProjectTargets(hooks[project], channels[project], logDrained)
		}
	}
	return nil
}

// matchProjectTargets gives an event the targets of its project that ask for it.
func (e *batchEvent) matchProjectTargets(hooks []store.OutboxWebhookTarget, channels []store.OutboxChannelTarget, drained bool) {
	switch {
	case e.pipeline != nil:
		e.hooks = pipelineHooks(hooks, *e.pipeline)
	case e.approval != nil:
		e.hooks = typeHooks(hooks, e.approval.eventType)
	case e.stage != nil:
		e.channels = channels
	case e.held != nil:
		e.hooks = typeHooks(hooks, domain.WebhookEventWorkflowRunVersionHeld)
		e.channels = channels
	case e.cleanup != nil:
		e.hooks = typeHooks(hooks, domain.WebhookEventCleanupFailed)
		e.channels = channels
	case e.insight != nil:
		e.matchInsight(hooks, channels)
	default:
		e.matchRunTargets(hooks, channels, drained)
	}
}

// matchRunTargets gives a run event the targets of its project that ask for it.
func (e *batchEvent) matchRunTargets(hooks []store.OutboxWebhookTarget, channels []store.OutboxChannelTarget, drained bool) {
	e.hooks = stateHooks(hooks, e.run.State)
	if e.finished() {
		e.channels = channels
		e.drained = drained
	}
}

// stateHooks are the subscriptions that ask for a run of any kind entering a state.
func stateHooks(hooks []store.OutboxWebhookTarget, status string) []hookMatch {
	state, _ := runState(status)
	var matches []hookMatch
	for _, hook := range hooks {
		if eventType := subscribedType(hook.EventTypes, state); eventType != "" {
			matches = append(matches, hookMatch{target: hook, eventType: eventType})
		}
	}
	return matches
}

// listRunDetails reads the runs something is to be sent about, with the result of
// those a subscription is told about, and the runs whose stream is told an error.
func listRunDetails(ctx context.Context, tx Store, events []*batchEvent) (map[string]store.OutboxRunDetail, error) {
	var runIDs, withResult []string
	for _, e := range events {
		change, ok := e.runChange()
		if !ok {
			continue
		}
		if len(e.hooks) > 0 {
			withResult = append(withResult, change.RunID)
		}
		if len(e.hooks) > 0 || len(e.channels) > 0 || (e.fansOut() && reportsError(*e.run)) {
			runIDs = append(runIDs, change.RunID)
		}
	}
	if len(runIDs) == 0 {
		return nil, nil //nolint:nilnil // nothing to load; reading a nil map is safe
	}
	slices.Sort(runIDs)
	slices.Sort(withResult)
	details, err := tx.ListOutboxRunDetails(ctx, relayScope, slices.Compact(runIDs), slices.Compact(withResult), false)
	if err != nil {
		return nil, fmt.Errorf("load run details: %w", err)
	}
	return details, nil
}

// createdWaits are the ids of the event waits the events create.
func createdWaits(events []*batchEvent) []string {
	var ids []string
	for _, e := range events {
		if e.waitID != "" {
			ids = append(ids, e.waitID)
		}
	}
	return ids
}

// listWaits reads the event waits with the ids, which it may reorder.
func listWaits(ctx context.Context, tx Store, ids []string) (map[string]store.OutboxEventWait, error) {
	if len(ids) == 0 {
		return nil, nil //nolint:nilnil // nothing to load; reading a nil map is safe
	}
	slices.Sort(ids)
	waits, err := tx.ListOutboxEventWaits(ctx, relayScope, slices.Compact(ids))
	if err != nil {
		return nil, fmt.Errorf("load event waits: %w", err)
	}
	return waits, nil
}

// build turns a run event and its matches into rows. The event gets all of them
// or, on an error, none.
func (r *Relay) build(e *batchEvent, detail store.OutboxRunDetail, due time.Time) error {
	entry, err := auditEntry(e.event, *e.run)
	if err != nil {
		return &sinkError{sink: sinkAudit, err: err}
	}
	webhooks, err := r.webhookRows(e, detail, due)
	if err != nil {
		return &sinkError{sink: sinkWebhook, err: err}
	}
	notifications, err := notificationRows(e, detail, due)
	if err != nil {
		return &sinkError{sink: sinkNotification, err: err}
	}
	e.entry, e.webhooks, e.notifications = entry, webhooks, notifications
	if e.drained {
		e.drainRun = &store.OutboxLogDrainRun{
			ProjectID: e.event.ProjectID, RunID: e.run.RunID,
			EventID: e.event.ID, EventSeq: e.event.Seq, EventVersion: e.event.Version,
		}
	}
	return nil
}

func (r *Relay) buildPipeline(e *batchEvent, detail store.OutboxRunDetail, due time.Time) error {
	rows := func() ([]store.OutboxWebhookDelivery, error) { return r.webhookRows(e, detail, due) }
	if e.pipeline.undoChange {
		rows = func() ([]store.OutboxWebhookDelivery, error) { return r.undoWebhookRows(e, due) }
	}
	webhooks, err := rows()
	if err != nil {
		return &sinkError{sink: sinkWebhook, err: err}
	}
	if asked, ok := readAsked(e.pipeline.Asked, domain.RunKindPipeline); ok && e.event.Topic == topicPipelineRunCreated {
		entry, err := asked.entry(e.event, e.pipeline.PipelineID, e.pipeline.PipelineRunID, string(e.pipeline.State))
		if err != nil {
			return &sinkError{sink: sinkAudit, err: err}
		}
		e.entry = entry
	}
	e.webhooks = webhooks
	return nil
}
