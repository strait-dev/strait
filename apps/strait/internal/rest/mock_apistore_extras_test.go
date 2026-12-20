package rest

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// runTokenStateOverrides is a per-mock map of overrides for the manually-added
// runTokenStateGetter shim. The map is keyed by the *APIStoreMock pointer so
// the override remains scoped to a single mock instance.
var runTokenStateOverrides mockKeyed[func(context.Context, string) (domain.RunStateName, int, string, error)]

// SetRunTokenStateFunc lets tests opt in to the runTokenStateGetter contract
// on APIStoreMock without regenerating moq. Production stores implement this
// directly; runTokenAuth fails closed when neither path is available.
func (mock *APIStoreMock) SetRunTokenStateFunc(fn func(context.Context, string) (domain.RunStateName, int, string, error)) {
	runTokenStateOverrides.set(mock, fn)
}

// GetRunTokenState is the manual implementation of the runTokenStateGetter
// interface on the moq-generated APIStoreMock. The default is a running run
// that still holds the claim the test tokens carry.
func (mock *APIStoreMock) GetRunTokenState(ctx context.Context, id string) (store.RunTokenState, error) {
	fn, _ := runTokenStateOverrides.get(mock)
	state, err := fakeRunTokenState(domain.RunStateRunning, 1, "", nil)
	if fn != nil {
		state, err = fakeRunTokenState(fn(ctx, id))
	}
	if kind, ok := runTokenKindOverrides.get(mock); ok && err == nil {
		state.Kind = kind
	}
	return state, err
}

// runTokenKindOverrides is the kind of run the fake token state reports, per mock. Without one the kind is
// empty, which the SDK plane reads as a job.
var runTokenKindOverrides mockKeyed[domain.RunKind]

// SetRunTokenKind sets the kind of run GetRunTokenState reports.
func (mock *APIStoreMock) SetRunTokenKind(kind domain.RunKind) {
	runTokenKindOverrides.set(mock, kind)
}

// testTokenClaim is the claim generation the test run tokens carry.
const testTokenClaim = 1

// fakeRunTokenState is the row a fake store reports for a run still held under
// testTokenClaim. A run in waiting or paused carries the next generation.
func fakeRunTokenState(state domain.RunStateName, attempt int, projectID string, err error) (store.RunTokenState, error) {
	if err != nil {
		return store.RunTokenState{}, err
	}
	generation := int64(testTokenClaim)
	if state == domain.RunStateWaiting || state == domain.RunStatePaused {
		generation++
	}
	return store.RunTokenState{
		State: state, Attempt: max(attempt, 1), ClaimGeneration: generation, ProjectID: projectID,
	}, nil
}

// ReplayAuditEventDeadletter is the manual implementation of the atomic
// dead-letter replayer on the moq-generated APIStoreMock. The production store
// runs the steps in one transaction; the mock mirrors the sequence by delegating
// to the configured Get/Create/Mark/Delete funcs so existing tests keep working.
// Any step's error surfaces as the method's error (matching the all-or-nothing
// transactional contract).
func (mock *APIStoreMock) ReplayAuditEventDeadletter(ctx context.Context, id, projectID, newEventID string) (*domain.AuditEvent, bool, error) {
	ev, err := mock.GetAuditEventDeadletter(ctx, id, projectID)
	if err != nil {
		return nil, false, err
	}
	if ev == nil {
		return nil, false, nil
	}
	newEvent := *ev
	newEvent.ID = newEventID
	if err := mock.AppendAuditEvents(ctx, &newEvent); err != nil {
		return nil, false, err
	}
	if err := mock.MarkAuditDeadletterReclaimed(ctx, id, newEvent.ID); err != nil {
		return nil, false, err
	}
	if err := mock.DeleteAuditEventDeadletter(ctx, id, projectID); err != nil {
		return nil, false, err
	}
	return &newEvent, true, nil
}

// CreateRotatedAPIKeyScoped is the manual implementation of the atomic rotation method
// on the moq-generated APIStoreMock. The production store runs CreateAPIKey and
// MarkAPIKeyRotated in a single transaction; the mock mirrors that by delegating
// to the configured CreateAPIKeyFunc and MarkAPIKeyRotatedFunc so existing
// rotation tests keep working. A MarkAPIKeyRotated failure surfaces as this
// method's error with no compensating revoke, matching the transactional
// rollback (no orphaned active key).
func (mock *APIStoreMock) CreateRotatedAPIKeyScoped(ctx context.Context, _ store.ProjectScope, oldKeyID string, newKey *domain.APIKey, graceExpiresAt time.Time) error {
	if err := mock.CreateAPIKey(ctx, newKey); err != nil {
		return err
	}
	return mock.MarkAPIKeyRotated(ctx, oldKeyID, newKey.ID, graceExpiresAt)
}

// perAuditEvent adapts a stub that takes one audit event to the batch append.
func perAuditEvent(fn func(context.Context, *domain.AuditEvent) error) func(context.Context, ...*domain.AuditEvent) error {
	return func(ctx context.Context, events ...*domain.AuditEvent) error {
		for _, ev := range events {
			if err := fn(ctx, ev); err != nil {
				return err
			}
		}
		return nil
	}
}

var deadLetterRefusals mockKeyed[func(string) error]

// SetDeadLetterRefusal makes ReplayDeadLetter refuse the runs fn returns an
// error for, as the store does for one that is not a dead letter any more.
func (mock *APIStoreMock) SetDeadLetterRefusal(fn func(runID string) error) {
	deadLetterRefusals.set(mock, fn)
}

// ReplayDeadLetter runs enqueue and then the audit write, as the store does in
// one transaction.
func (mock *APIStoreMock) ReplayDeadLetter(ctx context.Context, _ store.TenantScope, runID string, audit *domain.AuditEvent, enqueue func(context.Context, store.DBTX) error) error {
	refusal, _ := deadLetterRefusals.get(mock)
	if refusal != nil {
		if err := refusal(runID); err != nil {
			return err
		}
	}
	if err := enqueue(ctx, nil); err != nil {
		return err
	}
	if audit == nil {
		return nil
	}
	return mock.AppendAuditEvents(ctx, audit)
}

// HasRateLimitedJob finds none: a mock store holds no request transaction, which is when it is asked.
func (mock *APIStoreMock) HasRateLimitedJob(context.Context, store.ProjectScope, []string) (bool, error) {
	return false, nil
}

// LockDeadLetterRuns locks nothing: the mock holds no rows.
func (mock *APIStoreMock) LockDeadLetterRuns(context.Context, store.ProjectScope, []string) error {
	return nil
}

// LockPipelineRunLimits locks nothing: the mock starts no runs.
func (mock *APIStoreMock) LockPipelineRunLimits(context.Context, store.ProjectScope, []string) error {
	return nil
}

// ListDeadLetterRunIDs reads the ids of what ListDeadLetterRuns returns.
func (mock *APIStoreMock) ListDeadLetterRunIDs(ctx context.Context, scope store.TenantScope, limit int) ([]string, error) {
	runs, err := mock.ListDeadLetterRunsScoped(ctx, scope, limit, nil)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(runs))
	for i := range runs {
		run := &runs[i]
		ids = append(ids, run.ID)
	}
	return ids, nil
}

// eventDispatchMockTable stands in for the events table of one mock. A mock has
// no transaction, so a row appears only when SetEventOutcomes runs, which is the
// last write of a dispatch that commits.
type eventDispatchMockTable struct {
	accepted  map[string]domain.InboundEvent // by id, not yet committed
	committed map[string]domain.InboundEvent // by source and dedupe key, or id
}

var (
	eventDispatchMockMu     sync.Mutex
	eventDispatchMockTables mockKeyed[*eventDispatchMockTable]
)

func eventDispatchMockTableOf(mock *APIStoreMock) *eventDispatchMockTable {
	return eventDispatchMockTables.getOrCreate(mock, func() *eventDispatchMockTable {
		return &eventDispatchMockTable{
			accepted:  map[string]domain.InboundEvent{},
			committed: map[string]domain.InboundEvent{},
		}
	})
}

func eventDispatchMockKey(event *domain.InboundEvent) string {
	if event.DedupeKey == "" {
		return event.ID
	}
	return event.SourceID + "\x00" + event.DedupeKey
}

// CountChildRunsForUpdate reports no children unless a test sets the count.
func (mock *APIStoreMock) CountChildRunsForUpdate(_ context.Context, _ store.ProjectScope, parentRunID string) (int, error) {
	if fn, ok := triggerChildCounts.get(mock); ok {
		return fn(parentRunID), nil
	}
	return 0, nil
}

// triggerChildCounts holds the child count a test gives a mock store.
var triggerChildCounts mockKeyed[func(string) int]

// AcceptEvent mirrors the dedupe of the production store, without the window.
func (mock *APIStoreMock) AcceptEvent(_ context.Context, scope store.ProjectScope, event *domain.InboundEvent, _ time.Duration) (bool, error) {
	if err := scope.Stamp(&event.ProjectID); err != nil {
		return false, err
	}
	eventDispatchMockMu.Lock()
	defer eventDispatchMockMu.Unlock()
	table := eventDispatchMockTableOf(mock)
	if stored, ok := table.committed[eventDispatchMockKey(event)]; ok {
		*event = stored
		return true, nil
	}
	table.accepted[event.ID] = *event
	return false, nil
}

// setEventSenders keeps the senders of an event, as store.SetEventSenders does.
func (mock *APIStoreMock) setEventSenders(eventID, encoded string) error {
	var senders domain.EventSenders
	if err := json.Unmarshal([]byte(encoded), &senders); err != nil {
		return err
	}
	eventDispatchMockMu.Lock()
	defer eventDispatchMockMu.Unlock()
	table := eventDispatchMockTableOf(mock)
	for _, events := range []map[string]domain.InboundEvent{table.accepted, table.committed} {
		for key := range events {
			if event := events[key]; event.ID == eventID {
				event.Senders = &senders
				events[key] = event
			}
		}
	}
	return nil
}

func (mock *APIStoreMock) SetEventOutcomes(_ context.Context, _ store.ProjectScope, eventID string, outcomes []domain.InboundEventOutcome) error {
	eventDispatchMockMu.Lock()
	defer eventDispatchMockMu.Unlock()
	table := eventDispatchMockTableOf(mock)
	event, ok := table.accepted[eventID]
	if !ok {
		for key := range table.committed {
			if table.committed[key].ID == eventID {
				event, ok = table.committed[key], true
			}
		}
	}
	if !ok {
		return store.ErrInboundEventNotFound
	}
	event.Outcomes = append([]domain.InboundEventOutcome(nil), outcomes...)
	table.committed[eventDispatchMockKey(&event)] = event
	return nil
}

// GetLatestPipelineCanary answers with whatever a test set as the active canary:
// no API test needs an ended one.
func (mock *APIStoreMock) GetLatestPipelineCanary(ctx context.Context, scope store.ProjectScope, pipelineID string) (*domain.CanaryDeployment, error) {
	if mock.GetActiveCanaryDeploymentFunc == nil {
		return nil, domain.ErrCanaryNotFound
	}
	return mock.GetActiveCanaryDeploymentFunc(ctx, scope, pipelineID)
}

// GetRunEnvironmentID reports a run in no environment: the environment rule for
// child runs is proven against Postgres.
func (mock *APIStoreMock) GetRunEnvironmentID(context.Context, store.ProjectScope, string) (string, error) {
	return "", nil
}

// The scoped reads by id answer as the store does: what the unscoped fake
// returns, when it belongs to the scope.

func (mock *APIStoreMock) GetRunScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.JobRun, error) {
	run, err := mock.GetRun(ctx, id)
	if err == nil && run != nil && (run.ProjectID != scope.ProjectID() || !mock.jobInEnvironment(ctx, scope, run.JobID)) {
		return nil, store.ErrRunNotFound
	}
	return run, err
}

func (mock *APIStoreMock) GetJobScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.Job, error) {
	job, err := mock.GetJob(ctx, id)
	if err != nil || job == nil {
		return job, err
	}
	bound, environmentBound := scope.(store.Scope)
	if job.ProjectID != scope.ProjectID() || (environmentBound && job.EnvironmentID != bound.EnvironmentID()) {
		return nil, store.ErrJobNotFound
	}
	return job, nil
}

func (mock *APIStoreMock) GetPipelineScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.Pipeline, error) {
	pipeline, err := mock.GetPipeline(ctx, id)
	if err == nil && pipeline != nil && pipeline.ProjectID != scope.ProjectID() {
		return nil, store.ErrPipelineNotFound
	}
	return pipeline, err
}

func (mock *APIStoreMock) GetPipelineRunScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.PipelineRun, error) {
	run, err := mock.GetPipelineRun(ctx, id)
	if err == nil && run != nil && run.ProjectID != scope.ProjectID() {
		return nil, store.ErrPipelineRunNotFound
	}
	return run, err
}

func (mock *APIStoreMock) GetWebhookSubscriptionScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.WebhookSubscription, error) {
	sub, err := mock.GetWebhookSubscription(ctx, id)
	if err == nil && sub != nil && sub.ProjectID != scope.ProjectID() {
		return nil, store.ErrWebhookSubscriptionNotFound
	}
	return sub, err
}

func (mock *APIStoreMock) ListStepsByPipelineScoped(ctx context.Context, _ store.ProjectScope, pipelineID string) ([]domain.PipelineStep, error) {
	return mock.ListStepsByPipeline(ctx, pipelineID)
}

func (mock *APIStoreMock) ListStepsByPipelineVersionScoped(ctx context.Context, _ store.ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error) {
	return mock.ListStepsByPipelineVersion(ctx, pipelineID, version)
}

func (mock *APIStoreMock) ListStepRunsByPipelineRunScoped(ctx context.Context, _ store.TenantScope, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error) {
	return mock.ListStepRunsByPipelineRun(ctx, pipelineRunID, limit, cursor)
}

func (mock *APIStoreMock) GetStepRunByPipelineRunAndRefScoped(ctx context.Context, _ store.ProjectScope, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
	return mock.GetStepRunByPipelineRunAndRef(ctx, pipelineRunID, stepRef)
}

func (mock *APIStoreMock) ListPipelineVersionsScoped(ctx context.Context, _ store.ProjectScope, pipelineID string, limit int) ([]domain.PipelineVersion, error) {
	return mock.ListPipelineVersions(ctx, pipelineID, limit)
}

func (mock *APIStoreMock) GetPipelineVersionByVersionIDScoped(ctx context.Context, _ store.ProjectScope, pipelineID, versionID string) (*domain.PipelineVersion, error) {
	return mock.GetPipelineVersionByVersionID(ctx, pipelineID, versionID)
}

func (mock *APIStoreMock) ListActivePipelineVersionsScoped(ctx context.Context, _ store.ProjectScope, pipelineID string) ([]store.ActiveVersion, error) {
	return mock.ListActivePipelineVersions(ctx, pipelineID)
}

// The fenced calls of the SDK on the mock. A test that does not care about the fence sets the
// plain funcs; the fenced forms answer from them, so a handler is exercised through the one call
// production makes. A test of the fence itself embeds the mock and overrides the fenced form.

func (mock *APIStoreMock) ListRunStateScoped(ctx context.Context, _ store.ProjectScope, runID string) ([]domain.RunState, error) {
	return mock.ListRunState(ctx, runID)
}

// EnsureRunActiveForAttempt answers from the run's token state: a run that is final, or that moved
// on from the claim the token holds, is a conflict, which the handler turns into the answer the
// token state gives.
func (mock *APIStoreMock) EnsureRunActiveForAttempt(ctx context.Context, _ store.ProjectScope, runID string, attempt int) error {
	current, err := mock.GetRunTokenState(ctx, runID)
	if err != nil {
		return err
	}
	claim, _ := ctx.Value(ctxRunClaimKey).(int64)
	if current.State.IsFinal() || (claim > 0 && runClaimSuperseded(current, attempt, claim)) {
		return store.ErrRunConflict
	}
	return nil
}

func (mock *APIStoreMock) InsertEventForActiveRun(ctx context.Context, _ store.ProjectScope, event *domain.RunEvent, _ int) error {
	return mock.InsertEvent(ctx, event)
}

func (mock *APIStoreMock) UpdateRunMetadataForActiveRun(ctx context.Context, _ store.ProjectScope, runID string, annotations map[string]string, _ int) error {
	return mock.UpdateRunMetadata(ctx, runID, annotations)
}

func (mock *APIStoreMock) UpdateHeartbeatForActiveRun(ctx context.Context, _ store.ProjectScope, runID string, _ int) error {
	return mock.UpdateHeartbeat(ctx, runID)
}

func (mock *APIStoreMock) CreateRunCheckpointForActiveRun(ctx context.Context, _ store.ProjectScope, checkpoint *domain.RunCheckpoint, _ int) error {
	return mock.CreateRunCheckpoint(ctx, checkpoint)
}

func (mock *APIStoreMock) UpsertRunStateForActiveRun(ctx context.Context, _ store.ProjectScope, state *domain.RunState, _ int) error {
	return mock.UpsertRunState(ctx, state)
}

func (mock *APIStoreMock) GetRunStateForActiveRun(ctx context.Context, _ store.ProjectScope, runID, key string, _ int) (*domain.RunState, error) {
	return mock.GetRunState(ctx, runID, key)
}

func (mock *APIStoreMock) ListRunStateForActiveRun(ctx context.Context, _ store.ProjectScope, runID string, _ int) ([]domain.RunState, error) {
	return mock.ListRunState(ctx, runID)
}

func (mock *APIStoreMock) DeleteRunStateForActiveRun(ctx context.Context, _ store.ProjectScope, runID, key string, _ int) error {
	return mock.DeleteRunState(ctx, runID, key)
}

func (mock *APIStoreMock) UpsertRunOutputForActiveRun(ctx context.Context, _ store.ProjectScope, output *domain.RunOutput, _ int) error {
	return mock.UpsertRunOutput(ctx, output)
}

func (mock *APIStoreMock) UpsertJobMemoryWithQuotaForActiveRun(ctx context.Context, _ store.ProjectScope, _ string, mem *domain.JobMemory, maxPerKey, maxPerJob, _ int) error {
	return mock.UpsertJobMemoryWithQuota(ctx, mem, maxPerKey, maxPerJob)
}

func (mock *APIStoreMock) GetJobMemoryForActiveRun(ctx context.Context, _ store.ProjectScope, _, jobID, key string, _ int) (*domain.JobMemory, error) {
	return mock.GetJobMemory(ctx, jobID, key)
}

func (mock *APIStoreMock) ListJobMemoryForActiveRun(ctx context.Context, _ store.ProjectScope, _, jobID string, _ int) ([]domain.JobMemory, error) {
	return mock.ListJobMemory(ctx, jobID)
}

func (mock *APIStoreMock) DeleteJobMemoryForActiveRun(ctx context.Context, _ store.ProjectScope, _, jobID, key string, _ int) error {
	return mock.DeleteJobMemory(ctx, jobID, key)
}

// debugModeOff holds the mocks whose runs have debug mode off. The runs of any other mock have it on.
var debugModeOff mockKeyed[bool]

func (mock *APIStoreMock) IsActiveRunInDebugMode(context.Context, store.ProjectScope, string, int) (bool, error) {
	off, _ := debugModeOff.get(mock)
	return !off, nil
}

func (mock *APIStoreMock) CreateRunResourceSnapshotForActiveRun(ctx context.Context, _ store.ProjectScope, snapshot *domain.RunResourceSnapshot, _ int) error {
	return mock.CreateRunResourceSnapshot(ctx, snapshot)
}

func (mock *APIStoreMock) UpdateRunStatusForActiveRunScoped(ctx context.Context, scope store.ProjectScope, runID string, from, to domain.RunStateName, fields map[string]any, _ int) error {
	return mock.UpdateRunStatusScoped(ctx, scope, runID, from, to, fields)
}

func (mock *APIStoreMock) ListWebhookDeliveriesFiltered(ctx context.Context, scope store.TenantScope, filter store.WebhookDeliveryFilter) ([]domain.WebhookDelivery, error) {
	deliveries, err := mock.ListWebhookDeliveries(ctx, scope.ProjectID(), filter.Status, filter.Limit, filter.Cursor)
	return slices.DeleteFunc(slices.Clone(deliveries), func(delivery domain.WebhookDelivery) bool {
		if filter.SubscriptionID != "" && delivery.SubscriptionID != filter.SubscriptionID {
			return true
		}
		return delivery.JobID != "" && !mock.jobInEnvironment(ctx, scope, delivery.JobID)
	}), err
}

func (mock *APIStoreMock) GetWebhookDeliveryScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.WebhookDelivery, error) {
	delivery, err := mock.GetWebhookDelivery(ctx, scope.ProjectID(), id)
	if err == nil && delivery != nil && delivery.JobID != "" && !mock.jobInEnvironment(ctx, scope, delivery.JobID) {
		return nil, store.ErrWebhookDeliveryNotFound
	}
	return delivery, err
}

func (mock *APIStoreMock) GetAuditEventScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.AuditEvent, error) {
	return mock.GetAuditEvent(ctx, scope.ProjectID(), id)
}

func (mock *APIStoreMock) GetJobHealthStatsScoped(ctx context.Context, _ store.ProjectScope, jobID string, since time.Time) (*store.JobHealthStats, error) {
	return mock.GetJobHealthStats(ctx, jobID, since)
}

func (mock *APIStoreMock) ListJobDependenciesScoped(ctx context.Context, _ store.ProjectScope, jobID string, limit int, cursor *domain.PageCursor) ([]domain.JobDependency, error) {
	return mock.ListJobDependencies(ctx, jobID, limit, cursor)
}

// GetJobDependencyListVersionScoped has no plain func on the mock: a list with no versioned row has
// version zero, which the cache treats as uncacheable.
func (mock *APIStoreMock) GetJobDependencyListVersionScoped(context.Context, store.ProjectScope, string) (int64, error) {
	return 0, nil
}

func (mock *APIStoreMock) ListPipelinesScoped(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.Pipeline, error) {
	return mock.ListPipelines(ctx, scope.ProjectID(), limit, cursor)
}

func (mock *APIStoreMock) ListPipelinesByTagScoped(ctx context.Context, scope store.TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.Pipeline, error) {
	return mock.ListPipelinesByTag(ctx, scope.ProjectID(), tagKey, tagValue, limit, cursor)
}

func (mock *APIStoreMock) ListPipelineRunsByProjectScoped(ctx context.Context, scope store.TenantScope, status *domain.PipelineRunStatus, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	return mock.ListPipelineRunsByProject(ctx, scope.ProjectID(), status, limit, cursor)
}

func (mock *APIStoreMock) ListPipelineRunsByTagScoped(ctx context.Context, scope store.TenantScope, tagKey, tagValue string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	return mock.ListPipelineRunsByTag(ctx, scope.ProjectID(), tagKey, tagValue, limit, cursor)
}

func (mock *APIStoreMock) ListDeadLetterRunsScoped(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error) {
	runs, err := mock.ListDeadLetterRuns(ctx, scope.ProjectID(), limit, cursor)
	return mock.runsInEnvironment(ctx, scope, runs), err
}

func (mock *APIStoreMock) ListDeadLetters(ctx context.Context, scope store.TenantScope, filter store.DeadLetterFilter) ([]domain.JobRun, error) {
	jobID := optionalString(filter.TargetID)
	if jobID == nil && filter.Masked == nil && mock.ListDeadLetterRunsFilteredFunc == nil {
		return mock.ListDeadLetterRunsScoped(ctx, scope, filter.Limit, filter.Cursor)
	}
	runs, err := mock.ListDeadLetterRunsFiltered(ctx, scope.ProjectID(), jobID, filter.Masked, filter.Limit, filter.Cursor)
	return mock.runsInEnvironment(ctx, scope, runs), err
}

func (mock *APIStoreMock) ListChildRunsScoped(ctx context.Context, scope store.TenantScope, parentRunID string, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error) {
	runs, err := mock.ListChildRuns(ctx, parentRunID, limit, cursor)
	return mock.runsInEnvironment(ctx, scope, runs), err
}

// ReadDebugBundle serves the bundle of GetDebugBundleFunc, as the snapshot of a store would.
func (mock *APIStoreMock) ReadDebugBundle(ctx context.Context, _ store.TenantScope, runID string, read func(*store.DebugBundleParts) error) error {
	bundle, err := mock.GetDebugBundle(ctx, runID)
	if err != nil {
		return err
	}
	return read(&store.DebugBundleParts{
		Head:              *bundle,
		Attempts:          debugPartOf(bundle.Attempts),
		Steps:             debugPartOf(bundle.Steps),
		StepRuns:          debugPartOf(bundle.StepRuns),
		StepDecisions:     debugPartOf(bundle.StepDecisions),
		Events:            debugPartOf(bundle.Events),
		Outputs:           debugPartOf(bundle.Outputs),
		Checkpoints:       debugPartOf(bundle.Checkpoints),
		ResourceSnapshots: debugPartOf(bundle.ResourceSnapshots),
	})
}

func debugPartOf[T any](rows []T) store.DebugPart[T] {
	return store.DebugPart[T]{Stored: len(rows), Rows: func(yield func(T, error) bool) {
		for _, row := range rows {
			if !yield(row, nil) {
				return
			}
		}
	}}
}

// hiddenRunOverrides is what ListHiddenRunIDs answers, per mock. Without one no run is hidden.
var hiddenRunOverrides mockKeyed[func([]string) ([]string, error)]

// SetHiddenRunsFunc sets which of the runs asked about are hidden.
func (mock *APIStoreMock) SetHiddenRunsFunc(fn func([]string) ([]string, error)) {
	hiddenRunOverrides.set(mock, fn)
}

func (mock *APIStoreMock) ListHiddenRunIDs(_ context.Context, _ store.TenantScope, ids []string) ([]string, error) {
	if fn, ok := hiddenRunOverrides.get(mock); ok {
		return fn(ids)
	}
	return nil, nil
}

func (mock *APIStoreMock) ListRunLineageScoped(ctx context.Context, scope store.TenantScope, runID string, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error) {
	runs, err := mock.ListRunLineage(ctx, runID, limit, cursor)
	return mock.runsInEnvironment(ctx, scope, runs), err
}

// jobInEnvironment reports whether a row of jobID is in the scope's environment.
// A fake row has no environment of its own, so it is in its job's: the store
// keeps the two apart when a job moves, which is proven against Postgres.
func (mock *APIStoreMock) jobInEnvironment(ctx context.Context, scope store.TenantScope, jobID string) bool {
	environmentID := tenantEnvironmentID(scope)
	if environmentID == "" || mock.GetJobFunc == nil {
		return true
	}
	job, err := mock.GetJob(ctx, jobID)
	return err == nil && job != nil && job.EnvironmentID == environmentID
}

func (mock *APIStoreMock) runsInEnvironment(ctx context.Context, scope store.TenantScope, runs []domain.JobRun) []domain.JobRun {
	return slices.DeleteFunc(slices.Clone(runs), func(run domain.JobRun) bool {
		return !mock.jobInEnvironment(ctx, scope, run.JobID)
	})
}

func (mock *APIStoreMock) GetLogDrainScoped(ctx context.Context, scope store.ProjectScope, drainID string) (*domain.LogDrain, error) {
	return mock.GetLogDrain(ctx, drainID, scope.ProjectID())
}

func (mock *APIStoreMock) ListLogDrainsScoped(ctx context.Context, scope store.ProjectScope) ([]domain.LogDrain, error) {
	return mock.ListLogDrains(ctx, scope.ProjectID())
}

func (mock *APIStoreMock) GetEventSourceScoped(ctx context.Context, scope store.ProjectScope, sourceID string) (*domain.EventSource, error) {
	return mock.GetEventSource(ctx, sourceID, scope.ProjectID())
}

func (mock *APIStoreMock) GetEventSourceByNameScoped(ctx context.Context, scope store.ProjectScope, name string) (*domain.EventSource, error) {
	return mock.GetEventSourceByName(ctx, scope.ProjectID(), name)
}

func (mock *APIStoreMock) ListEventSourcesScoped(ctx context.Context, scope store.ProjectScope) ([]domain.EventSource, error) {
	return mock.ListEventSources(ctx, scope.ProjectID())
}

func (mock *APIStoreMock) GetWorkerScoped(ctx context.Context, scope store.TenantScope, workerID string) (*domain.Worker, error) {
	return mock.GetWorker(ctx, workerID, scope.ProjectID())
}

func (mock *APIStoreMock) ListWorkersScoped(ctx context.Context, scope store.TenantScope, queueName string, limit, offset int) ([]domain.Worker, error) {
	return mock.ListWorkers(ctx, scope.ProjectID(), queueName, limit, offset)
}

func (mock *APIStoreMock) ListWorkerTasksByWorkerScoped(context.Context, store.TenantScope, string, domain.WorkerTaskStatus, int, int) ([]domain.WorkerTask, error) {
	return nil, nil
}

func (mock *APIStoreMock) FinalizeDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID, _, updatedBy string) (*domain.DeploymentVersion, error) {
	return mock.FinalizeDeploymentVersion(ctx, deploymentID, scope.ProjectID(), updatedBy)
}

func (mock *APIStoreMock) PromoteDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error) {
	return mock.PromoteDeploymentVersion(ctx, deploymentID, scope.ProjectID(), environment, updatedBy)
}

func (mock *APIStoreMock) RollbackDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID, environment, updatedBy string) (*domain.DeploymentVersion, error) {
	return mock.RollbackDeploymentVersion(ctx, deploymentID, scope.ProjectID(), environment, updatedBy)
}

func (mock *APIStoreMock) ReplayWebhookDeliveryScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.WebhookDelivery, error) {
	return mock.ReplayWebhookDelivery(ctx, scope.ProjectID(), id)
}

func (mock *APIStoreMock) StreamJobsScoped(ctx context.Context, scope store.TenantScope, fn func(*domain.Job) error) error {
	return mock.StreamJobs(ctx, scope.ProjectID(), fn)
}

func (mock *APIStoreMock) StreamRunsScoped(ctx context.Context, scope store.TenantScope, from, to time.Time, fn func(*domain.JobRun) error) error {
	return mock.StreamRuns(ctx, scope.ProjectID(), from, to, fn)
}

func (mock *APIStoreMock) StreamPipelinesScoped(ctx context.Context, scope store.TenantScope, fn func(*domain.Pipeline) error) error {
	return mock.StreamPipelines(ctx, scope.ProjectID(), fn)
}

func (mock *APIStoreMock) ListPipelineRunsScoped(ctx context.Context, _ store.TenantScope, pipelineID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineRun, error) {
	return mock.ListPipelineRuns(ctx, pipelineID, limit, cursor)
}

func (mock *APIStoreMock) ListAPIKeysByProjectScoped(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.APIKey, error) {
	return mock.ListAPIKeysByProject(ctx, scope.ProjectID(), limit, cursor)
}

func (mock *APIStoreMock) ListNotificationChannelsScoped(ctx context.Context, scope store.TenantScope) ([]domain.NotificationChannel, error) {
	return mock.ListNotificationChannels(ctx, scope.ProjectID())
}

func (mock *APIStoreMock) ListNotificationDeliveriesScoped(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.NotificationDelivery, error) {
	return mock.ListNotificationDeliveries(ctx, scope.ProjectID(), limit, cursor)
}

func (mock *APIStoreMock) GetNotificationChannelScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.NotificationChannel, error) {
	return mock.GetNotificationChannel(ctx, id, scope.ProjectID())
}

func (mock *APIStoreMock) UpdateNotificationChannelScoped(ctx context.Context, _ store.TenantScope, ch *domain.NotificationChannel) error {
	return mock.UpdateNotificationChannel(ctx, ch)
}

func (mock *APIStoreMock) DeleteNotificationChannelScoped(ctx context.Context, scope store.TenantScope, id string) error {
	return mock.DeleteNotificationChannel(ctx, id, scope.ProjectID())
}

func (mock *APIStoreMock) ListRunsByProjectScoped(ctx context.Context, scope store.TenantScope, filter store.RunListFilter) ([]domain.JobRun, error) {
	return mock.ListRunsByProject(ctx, scope.ProjectID(), filter.Status, filter.MetadataKey, filter.MetadataValue, filter.TriggeredBy, filter.BatchID, filter.PayloadContains, filter.ExecutionMode, filter.FailureReason, filter.Limit, filter.Cursor)
}

func (mock *APIStoreMock) ListRunWaits(ctx context.Context, scope store.TenantScope, filter store.RunWaitFilter) ([]domain.EventTrigger, error) {
	return mock.ListEventTriggersByProject(ctx, scope.ProjectID(), tenantEnvironmentID(scope), filter.Status, filter.RunID, filter.SourceType, filter.Limit, filter.Cursor)
}

// GetRunWait looks in the listing a test set up.
func (mock *APIStoreMock) GetRunWait(ctx context.Context, scope store.TenantScope, waitID string) (*domain.EventTrigger, error) {
	waits, err := mock.ListRunWaits(ctx, scope, store.RunWaitFilter{Limit: maxPageLimit})
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(waits, func(wait domain.EventTrigger) bool { return wait.ID == waitID })
	if i < 0 {
		return nil, store.ErrEventTriggerNotFound
	}
	return &waits[i], nil
}

func (mock *APIStoreMock) GetEventTriggerStatsScoped(ctx context.Context, scope store.TenantScope) (*store.EventTriggerStats, error) {
	return mock.GetEventTriggerStats(ctx, scope.ProjectID(), tenantEnvironmentID(scope))
}

// tenantEnvironmentID is the environment of a scope, or "" for a project-wide scope.
func tenantEnvironmentID(scope store.TenantScope) string {
	if env, ok := scope.(store.Scope); ok {
		return env.EnvironmentID()
	}
	return ""
}

func (mock *APIStoreMock) GetUserPermissionsScoped(ctx context.Context, scope store.ProjectScope, userID string) ([]string, error) {
	return mock.GetUserPermissions(ctx, scope.ProjectID(), userID)
}

func (mock *APIStoreMock) ListProjectRolesScoped(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.ProjectRole, error) {
	return mock.ListProjectRoles(ctx, scope.ProjectID(), limit, cursor)
}

func (mock *APIStoreMock) GetMemberRoleScoped(ctx context.Context, scope store.ProjectScope, userID string) (*domain.ProjectMemberRole, error) {
	return mock.GetMemberRole(ctx, scope.ProjectID(), userID)
}

func (mock *APIStoreMock) ListProjectMembersScoped(ctx context.Context, scope store.ProjectScope, limit int, cursor *domain.PageCursor) ([]domain.ProjectMemberRole, error) {
	return mock.ListProjectMembers(ctx, scope.ProjectID(), limit, cursor)
}

// KeepRunPaused finds no budget that holds the run.
func (mock *APIStoreMock) KeepRunPaused(context.Context, store.TenantScope, string) (bool, error) {
	return false, nil
}

// LockProjectAdmins finds no admin, so a role change of a caller who is not one goes through.
func (mock *APIStoreMock) LockProjectAdmins(context.Context, store.ProjectScope) ([]string, error) {
	return nil, nil
}

// GetRunCheckpointBySequence looks in the checkpoint listing a test set up.
func (mock *APIStoreMock) GetRunCheckpointBySequence(ctx context.Context, _ store.ProjectScope, runID string, sequence int) (*domain.RunCheckpoint, error) {
	checkpoints, err := mock.ListRunCheckpoints(ctx, runID, maxPageLimit, nil)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(checkpoints, func(c domain.RunCheckpoint) bool { return c.Sequence == sequence })
	if i < 0 {
		return nil, store.ErrCheckpointNotFound
	}
	return &checkpoints[i], nil
}

// ListMemberUserIDsByRolesScoped filters the member listing a test set up the
// way the store's query filters the table.
func (mock *APIStoreMock) ListMemberUserIDsByRolesScoped(ctx context.Context, scope store.ProjectScope, roleIDs []string) ([]string, error) {
	members, err := mock.ListProjectMembers(ctx, scope.ProjectID(), maxPageLimit+1, nil)
	if err != nil {
		return nil, err
	}
	var userIDs []string
	for i := range members {
		if slices.Contains(roleIDs, members[i].RoleID) {
			userIDs = append(userIDs, members[i].UserID)
		}
	}
	return userIDs, nil
}

func (mock *APIStoreMock) GetResourcePoliciesScoped(ctx context.Context, scope store.ProjectScope, resourceType, resourceID, userID string) ([]string, error) {
	return mock.GetResourcePolicies(ctx, scope.ProjectID(), resourceType, resourceID, userID)
}

func (mock *APIStoreMock) ListResourcePoliciesScoped(ctx context.Context, scope store.ProjectScope, resourceType, resourceID string, limit int, cursor *domain.PageCursor) ([]domain.ResourcePolicy, error) {
	return mock.ListResourcePolicies(ctx, scope.ProjectID(), resourceType, resourceID, limit, cursor)
}

func (mock *APIStoreMock) ListTagPoliciesScoped(ctx context.Context, scope store.ProjectScope, resourceType, userID string, limit int, cursor *domain.PageCursor) ([]domain.TagPolicy, error) {
	return mock.ListTagPolicies(ctx, scope.ProjectID(), resourceType, userID, limit, cursor)
}

func (mock *APIStoreMock) GetTagPolicyActionsScoped(ctx context.Context, scope store.ProjectScope, resourceType, userID string, tags map[string]string) ([]string, error) {
	return mock.GetTagPolicyActions(ctx, scope.ProjectID(), resourceType, userID, tags)
}

func (mock *APIStoreMock) ListAuditEventsScoped(ctx context.Context, scope store.ProjectScope, actorID, resourceType, resourceID string, limit int, cursor *domain.PageCursor, from, to *time.Time, ascending bool) ([]domain.AuditEvent, error) {
	return mock.ListAuditEvents(ctx, scope.ProjectID(), actorID, resourceType, resourceID, limit, cursor, from, to, ascending)
}

func (mock *APIStoreMock) GetPipelinePolicyByProjectScoped(ctx context.Context, scope store.ProjectScope) (*domain.PipelinePolicy, error) {
	return mock.GetPipelinePolicyByProject(ctx, scope.ProjectID())
}

// GetDeploymentVersionScoped finds a deployment with a plain manifest when the test does not say.
func (mock *APIStoreMock) GetDeploymentVersionScoped(ctx context.Context, scope store.TenantScope, deploymentID string) (*domain.DeploymentVersion, error) {
	if mock.GetDeploymentVersionFunc == nil {
		return &domain.DeploymentVersion{ID: deploymentID, ProjectID: scope.ProjectID(), ManifestFormat: domain.DeploymentManifestJSON}, nil
	}
	return mock.GetDeploymentVersion(ctx, deploymentID, scope.ProjectID())
}

func (mock *APIStoreMock) ListDeploymentVersionsScoped(ctx context.Context, scope store.TenantScope, environment string, limit int, cursor *domain.PageCursor) ([]domain.DeploymentVersion, error) {
	return mock.ListDeploymentVersions(ctx, scope.ProjectID(), environment, limit, cursor)
}

func (mock *APIStoreMock) GetPerformanceAnalyticsScoped(ctx context.Context, scope store.ProjectScope, periodHours int) (*store.PerformanceAnalytics, error) {
	return mock.GetPerformanceAnalytics(ctx, scope.ProjectID(), periodHours)
}

func (mock *APIStoreMock) GetCostAnalyticsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) (*store.CostAnalytics, error) {
	return mock.GetCostAnalytics(ctx, scope.ProjectID(), from, to)
}

func (mock *APIStoreMock) GetCostTrendsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) ([]store.CostTrendPoint, error) {
	return mock.GetCostTrends(ctx, scope.ProjectID(), from, to)
}

func (mock *APIStoreMock) GetTopCostsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time, limit int) ([]store.TopCostItem, error) {
	return mock.GetTopCosts(ctx, scope.ProjectID(), from, to, limit)
}

func (mock *APIStoreMock) GetCostOutliersScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time, threshold float64) ([]store.CostOutlier, error) {
	return mock.GetCostOutliers(ctx, scope.ProjectID(), from, to, threshold)
}

func (mock *APIStoreMock) GetApprovalStatsScoped(ctx context.Context, scope store.ProjectScope, from, to time.Time) (*store.ApprovalStats, error) {
	return mock.GetApprovalStats(ctx, scope.ProjectID(), from, to)
}

func (mock *APIStoreMock) GetQueueStatsScoped(ctx context.Context, _ store.TenantScope) (*store.QueueStats, error) {
	return mock.QueueStats(ctx)
}

// CreateJobWithinLimit creates the job: a mock holds no rows to count.
func (mock *APIStoreMock) CreateJobWithinLimit(ctx context.Context, job *domain.Job) error {
	limitedJobCreates.set(mock, limitedJobCreatesOf(mock)+1)
	return mock.CreateJob(ctx, job)
}

// LockJobCreate has nothing to lock.
func (mock *APIStoreMock) LockJobCreate(context.Context, store.ProjectScope) error { return nil }

// limitedJobCreates counts the jobs a mock store created under a limit.
var limitedJobCreates mockKeyed[int]

func limitedJobCreatesOf(mock *APIStoreMock) int {
	n, _ := limitedJobCreates.get(mock)
	return n
}

// ListUndoSteps and ListUndoStepWork answer that no undo made a plan and that no step left anything
// behind. The plan itself is proved in internal/pipelines.
func (mock *APIStoreMock) ListUndoSteps(context.Context, store.TenantScope, string) ([]domain.CompensationRun, error) {
	return nil, nil
}

func (mock *APIStoreMock) ListUndoStepWork(context.Context, store.TenantScope, string) ([]store.UndoStepWork, error) {
	return nil, nil
}

// The estimates and simulations of a mock store hold nothing. What they read and write is
// proved on Postgres.
func (mock *APIStoreMock) GetJobCostEstimateScoped(_ context.Context, _ store.ProjectScope, jobID string) (*domain.JobCostEstimate, error) {
	return &domain.JobCostEstimate{JobID: jobID}, nil
}

func (mock *APIStoreMock) ListTypicalStepTimes(context.Context, store.TenantScope, string) (map[string]time.Duration, error) {
	return map[string]time.Duration{}, nil
}

func (mock *APIStoreMock) ListStepProgressScoped(context.Context, store.ProjectScope, string) ([]domain.PipelineStepRun, error) {
	return nil, nil
}

func (mock *APIStoreMock) ListRunCostsScoped(context.Context, store.ProjectScope, []string) (map[string]int64, error) {
	return map[string]int64{}, nil
}

func (mock *APIStoreMock) CreatePipelineSimulation(context.Context, store.ProjectScope, *domain.PipelineSimulation) error {
	return nil
}

func (mock *APIStoreMock) GetPipelineSimulationScoped(context.Context, store.ProjectScope, string, string) (*domain.PipelineSimulation, error) {
	return nil, store.ErrPipelineSimulationNotFound
}

func (mock *APIStoreMock) GetSharedPipelineSimulation(context.Context, store.ProjectScope, string) (*domain.PipelineSimulation, error) {
	return nil, store.ErrPipelineSimulationNotFound
}

func (mock *APIStoreMock) SharePipelineSimulation(context.Context, store.ProjectScope, string, string, string, time.Duration) (time.Time, error) {
	return time.Time{}, store.ErrPipelineSimulationNotFound
}

func (mock *APIStoreMock) RevokePipelineSimulationShare(context.Context, store.ProjectScope, string, string) error {
	return store.ErrPipelineSimulationNotFound
}

// ClaimEventSignature is the manual implementation of the replay claim on the moq-generated
// APIStoreMock. The production store keeps the claim as an idempotency key, so the mock takes it
// through the configured TryAcquireIdempotencyKeyFunc.
func (mock *APIStoreMock) ClaimEventSignature(ctx context.Context, scope store.ProjectScope, key string, ttl time.Duration) error {
	status, _, _, _, err := mock.TryAcquireIdempotencyKey(ctx, scope, key, "", ttl)
	if err != nil {
		return err
	}
	if status != store.IdempotencyAcquired {
		return store.ErrEventSignatureUsed
	}
	return nil
}

// LockForEdit locks nothing in a mock store, which has no rows. The lock is proved on Postgres.
func (mock *APIStoreMock) LockForEdit(context.Context, store.ProjectScope, store.EditedRow, string) error {
	return nil
}

// LockProjectConfig and ShareProjectConfig always succeed: a mock has no transaction to hold a lock.
func (mock *APIStoreMock) LockProjectConfig(context.Context, store.ProjectScope) error { return nil }

func (mock *APIStoreMock) ShareProjectConfig(context.Context, store.ProjectScope) error { return nil }

// ReadProjectConfig finds an empty project, and the writes of a bundle's own succeed: the apply of a
// bundle is tested over PostgreSQL.
func (mock *APIStoreMock) ReadProjectConfig(context.Context, store.ProjectScope) (*store.ProjectConfig, error) {
	return &store.ProjectConfig{}, nil
}

// ListWebhookSubscriptionsPage is one page with what ListWebhookSubscriptionsFunc answers.
func (mock *APIStoreMock) ListWebhookSubscriptionsPage(ctx context.Context, scope store.ProjectScope, _ int, _ *domain.PageCursor) ([]domain.WebhookSubscription, error) {
	return mock.ListWebhookSubscriptions(ctx, scope.ProjectID())
}

func (mock *APIStoreMock) ChangeWebhookSubscription(context.Context, store.ProjectScope, *domain.WebhookSubscription) error {
	return nil
}

func (mock *APIStoreMock) SetEnvironmentVariables(context.Context, store.TenantScope, *domain.Environment, map[string]string) error {
	return nil
}

func (mock *APIStoreMock) CreateSchedule(context.Context, store.TenantScope, *domain.Schedule) error {
	return nil
}

func (mock *APIStoreMock) UpdateSchedule(context.Context, store.TenantScope, string, domain.ScheduleChange) (*domain.Schedule, error) {
	return &domain.Schedule{}, nil
}

// GetDeliveryPause calls GetDeliveryPauseFunc when a test sets it.
func (mock *APIStoreMock) GetDeliveryPause(ctx context.Context) (*domain.DeliveryPause, error) {
	if mock.GetDeliveryPauseFunc != nil {
		return mock.GetDeliveryPauseFunc(ctx)
	}
	return nil, nil //nolint:nilnil // no pause
}

// PauseDeliveries calls PauseDeliveriesFunc when a test sets it.
func (mock *APIStoreMock) PauseDeliveries(ctx context.Context, by, reason string) (bool, error) {
	if mock.PauseDeliveriesFunc != nil {
		return mock.PauseDeliveriesFunc(ctx, by, reason)
	}
	return false, nil
}

// ResumeDeliveries calls ResumeDeliveriesFunc when a test sets it.
func (mock *APIStoreMock) ResumeDeliveries(ctx context.Context) (bool, error) {
	if mock.ResumeDeliveriesFunc != nil {
		return mock.ResumeDeliveriesFunc(ctx)
	}
	return false, nil
}

// GetWebhookURLReview calls GetWebhookURLReviewFunc when a test sets it.
func (mock *APIStoreMock) GetWebhookURLReview(ctx context.Context, scope store.ProjectScope) (*domain.WebhookURLReview, error) {
	if mock.GetWebhookURLReviewFunc != nil {
		return mock.GetWebhookURLReviewFunc(ctx, scope)
	}
	return &domain.WebhookURLReview{}, nil
}

// SetWebhookURLReview calls SetWebhookURLReviewFunc when a test sets it.
func (mock *APIStoreMock) SetWebhookURLReview(ctx context.Context, scope store.ProjectScope, enabled bool, by string) (bool, error) {
	if mock.SetWebhookURLReviewFunc != nil {
		return mock.SetWebhookURLReviewFunc(ctx, scope, enabled, by)
	}
	return false, nil
}

// ApproveWebhookURL calls ApproveWebhookURLFunc when a test sets it.
func (mock *APIStoreMock) ApproveWebhookURL(ctx context.Context, scope store.ProjectScope, id, by string) (*domain.ApprovedWebhookURL, error) {
	if mock.ApproveWebhookURLFunc != nil {
		return mock.ApproveWebhookURLFunc(ctx, scope, id, by)
	}
	return nil, store.ErrWebhookURLNotWaiting
}

// ListEventSubscriptions gives what the mock has for the source that the filter names.
func (mock *APIStoreMock) ListEventSubscriptions(ctx context.Context, scope store.TenantScope, filter store.EventSubscriptionFilter) ([]domain.EventSubscription, error) {
	return mock.ListEventSubscriptionsBySource(ctx, scope, filter.SourceID)
}

// The store of the event triggers locks the one it changes: the mock gives what it reads, and stores what it is given.
func (mock *APIStoreMock) LockEventSubscription(ctx context.Context, scope store.TenantScope, subID string) (*domain.EventSubscription, error) {
	return mock.GetEventSubscription(ctx, scope, subID)
}

func (mock *APIStoreMock) UpdateEventSubscription(_ context.Context, _ store.TenantScope, sub *domain.EventSubscription) (*domain.EventSubscription, error) {
	return sub, nil
}
