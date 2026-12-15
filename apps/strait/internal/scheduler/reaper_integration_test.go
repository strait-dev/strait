//go:build integration

package scheduler_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// Mock stores for the reaper passes. Each embeds a base that answers nothing and
// overrides the reads of the pass it drives.

// baseReaperStore provides stub implementations for all ReaperStore methods.
type baseReaperStore struct{}

func (baseReaperStore) DatabaseTime(context.Context) (time.Time, error) { return time.Now(), nil }

func (baseReaperStore) ListDLQDepthByJob(context.Context) ([]store.DLQJobDepth, error) {
	return nil, nil
}

func (baseReaperStore) ListStaleRuns(_ context.Context, _ time.Duration) ([]domain.JobRun, error) {
	return nil, nil
}

func (baseReaperStore) ListExpiredRuns(_ context.Context) ([]domain.JobRun, error) {
	return nil, nil
}

func (baseReaperStore) ListStepRunsByWorkflowRun(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.WorkflowStepRun, error) {
	return nil, nil
}

func (baseReaperStore) UpdateWorkflowRunStatusScoped(_ context.Context, _ store.ProjectScope, _ string, _, _ domain.WorkflowRunStatus, _ map[string]any) error {
	return nil
}

func (baseReaperStore) UpdateStepRunStatus(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
	return nil
}

func (baseReaperStore) GetRun(_ context.Context, _ string) (*domain.JobRun, error) {
	return nil, nil
}

func (baseReaperStore) GetStepRunByWorkflowRunAndRef(_ context.Context, _, _ string) (*domain.WorkflowStepRun, error) {
	return nil, nil
}

func (baseReaperStore) UpdateWorkflowStepApproval(_ context.Context, _ string, _ string, _ string, _ *time.Time, _ string) error {
	return nil
}

func (baseReaperStore) UpdateRunStatus(_ context.Context, _ string, _, _ domain.RunStateName, _ map[string]any) error {
	return nil
}

func (baseReaperStore) MoveRuns(_ context.Context, moves []store.RunMove) ([]error, error) {
	return make([]error, len(moves)), nil
}

func (baseReaperStore) DeleteWorkflowRunsFinishedBefore(_ context.Context, _ time.Time, _ int) (int64, error) {
	return 0, nil
}

func (baseReaperStore) UpdateEventTriggerStatus(_ context.Context, _ string, _ string, _ json.RawMessage, _ *time.Time, _ string) error {
	return nil
}

func (baseReaperStore) UpdateEventTriggerStatusFrom(_ context.Context, _, _, _ string, _ json.RawMessage, _ *time.Time, _ string) error {
	return nil
}

func (baseReaperStore) CancelNonTerminalStepRuns(_ context.Context, _ string, _ time.Time, _ string) (int64, error) {
	return 0, nil
}

func (baseReaperStore) CancelJobRunsByWorkflowRun(_ context.Context, _ string, _ time.Time, _ string) (int64, error) {
	return 0, nil
}

func (baseReaperStore) ListReceivedEventTriggersWithStaleSteps(_ context.Context) ([]domain.EventTrigger, error) {
	return nil, nil
}

func (baseReaperStore) DeleteEventTriggersFinishedBefore(_ context.Context, _ time.Time, _ int) (int64, error) {
	return 0, nil
}

func (baseReaperStore) ListAuditEventsDeadletter(_ context.Context, _ int) ([]domain.AuditEvent, []string, error) {
	return nil, nil, nil
}

func (baseReaperStore) ListAuditEventsDeadletterWithAttempts(_ context.Context, _ int) ([]domain.AuditEvent, []string, []store.AuditDeadletterAttemptInfo, error) {
	return nil, nil, nil, nil
}

func (baseReaperStore) IncrementAuditDeadletterAttempt(_ context.Context, _ string) error {
	return nil
}

func (baseReaperStore) MarkAuditDeadletterReclaimed(_ context.Context, _, _ string) error {
	return nil
}

func (baseReaperStore) ReplayAuditEventDeadletter(_ context.Context, _, _, _ string) (*domain.AuditEvent, bool, error) {
	return nil, false, nil
}

func (baseReaperStore) DeleteAuditDeadletterOlderThan(_ context.Context, _ time.Time) (map[string]int64, error) {
	return nil, nil
}

func (baseReaperStore) AppendAuditEvents(context.Context, ...*domain.AuditEvent) error {
	return nil
}

func (baseReaperStore) DeleteAuditEventDeadletter(_ context.Context, _, _ string) error {
	return nil
}

func (baseReaperStore) ArchiveConsumedOutboxBatch(_ context.Context, _ time.Duration, _ int) (int64, error) {
	return 0, nil
}

func (baseReaperStore) DeleteOutboxHistoryPastRetention(_ context.Context, _ time.Time, _ int) (int64, error) {
	return 0, nil
}

func (baseReaperStore) PurgeQuarantinedOutboxOlderThan(_ context.Context, _ time.Time, _ int) (int64, error) {
	return 0, nil
}

func (baseReaperStore) ResumeFromReceivedWait(_ context.Context, _, _ string) (bool, error) {
	return false, nil
}

func (baseReaperStore) GetJob(context.Context, string) (*domain.Job, error) {
	return nil, nil
}

func (baseReaperStore) GetJobsByIDs(context.Context, store.SystemScope, []string) (map[string]*domain.Job, error) {
	return nil, nil
}

func (baseReaperStore) ListStalledWorkflowRuns(context.Context, time.Duration) ([]domain.WorkflowRun, error) {
	return nil, nil
}

func (baseReaperStore) PurgeDeadAPIKeys(context.Context, time.Time, int) (int64, error) {
	return 0, nil
}

func (baseReaperStore) DeleteAuditDeadletterOlderThanWithAudit(context.Context, time.Time, int) (map[string]int64, error) {
	return nil, nil
}

func (baseReaperStore) ListOrphanedStepRuns(context.Context) ([]store.OrphanedStepRun, error) {
	return nil, nil
}

func (baseReaperStore) ResetStuckWebhookDeliveries(context.Context) (int64, error) {
	return 0, nil
}

func (baseReaperStore) ScheduleStepRepairs(context.Context, time.Duration, int) (int64, error) {
	return 0, nil
}

func (baseReaperStore) ListWaitingStepRunsWithoutWait(
	context.Context, time.Duration, int,
) ([]store.ApprovalStepMissingApproval, error) {
	return nil, nil
}

func (baseReaperStore) ReopenWaitingStepRun(context.Context, string) (bool, error) {
	return false, nil
}

func (baseReaperStore) ListQueueDepthByJob(context.Context) ([]store.QueueJobDepth, error) {
	return nil, nil
}

func (baseReaperStore) ListAPIKeysDueRotation(context.Context) ([]domain.APIKey, error) {
	return nil, nil
}

func (baseReaperStore) GetProjectQuota(context.Context, store.ProjectScope) (*store.ProjectQuota, error) {
	return nil, nil
}

func (baseReaperStore) StartAPIKeyRotation(context.Context, store.ProjectScope, string, *domain.APIKey) error {
	return nil
}

func (baseReaperStore) FinishAPIKeyRotation(context.Context, store.ProjectScope, string, string, time.Time, domain.AuditEvent) error {
	return nil
}

func (baseReaperStore) AbandonAPIKeyRotation(context.Context, store.ProjectScope, string, string) error {
	return nil
}

func (baseReaperStore) DisableAPIKeyAutoRotation(context.Context, string) error {
	return nil
}

func (baseReaperStore) ListApprovalsPastReminderPoint(context.Context) ([]domain.WorkflowStepApproval, error) {
	return nil, nil
}

func (baseReaperStore) ListEnabledNotificationChannels(context.Context, string) ([]domain.NotificationChannel, error) {
	return nil, nil
}

func (baseReaperStore) ListEnabledNotificationChannelsByProjectIDs(
	context.Context, []string,
) (map[string][]domain.NotificationChannel, error) {
	return nil, nil
}

func (baseReaperStore) CreateNotificationDelivery(context.Context, *domain.NotificationDelivery) error {
	return nil
}

func (baseReaperStore) GetWorkflowRun(context.Context, string) (*domain.WorkflowRun, error) {
	return nil, nil
}

func (baseReaperStore) GetRunsByIDs(context.Context, []string) (map[string]*domain.JobRun, error) {
	return map[string]*domain.JobRun{}, nil
}

func (baseReaperStore) GetWorkflowRunsByIDs(context.Context, []string) (map[string]*domain.WorkflowRun, error) {
	return nil, nil
}

// 1. monitorQueueDepth

// qdStore answers the queue depth query.
type qdStore struct {
	baseReaperStore
	listFn func(ctx context.Context) ([]store.QueueJobDepth, error)
}

func (s *qdStore) ListQueueDepthByJob(ctx context.Context) ([]store.QueueJobDepth, error) {
	if s.listFn != nil {
		return s.listFn(ctx)
	}
	return nil, nil
}

func TestIntegration_MonitorQueueDepth_WithItems(t *testing.T) {
	ctx := context.Background()
	called := atomic.Bool{}
	ms := &qdStore{
		listFn: func(_ context.Context) ([]store.QueueJobDepth, error) {
			called.Store(true)
			return []store.QueueJobDepth{
				{JobID: testutil.ID("job-1"), QueuedCount: 42, QueueDepthAlertThreshold: 10},
			}, nil
		},
	}

	r := scheduler.NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil)
	r.ReapOnce(ctx)
	require.True(t, called.Load())
}

func TestIntegration_MonitorQueueDepth_Empty(t *testing.T) {
	ctx := context.Background()
	ms := &qdStore{
		listFn: func(_ context.Context) ([]store.QueueJobDepth, error) {
			return nil, nil
		},
	}

	r := scheduler.NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil)
	// Should not panic with empty results.
	r.ReapOnce(ctx)
}

func TestIntegration_MonitorQueueDepth_StoreError(t *testing.T) {
	ctx := context.Background()
	ms := &qdStore{
		listFn: func(_ context.Context) ([]store.QueueJobDepth, error) {
			return nil, errSimulated
		},
	}

	r := scheduler.NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil)
	// Should not crash when the store returns an error.
	r.ReapOnce(ctx)
}

// 2. monitorDLQDepth

// dlqStore answers the dead letter depth query.
type dlqStore struct {
	baseReaperStore
	listFn func(ctx context.Context) ([]store.DLQJobDepth, error)
}

func (s *dlqStore) ListDLQDepthByJob(ctx context.Context) ([]store.DLQJobDepth, error) {
	if s.listFn != nil {
		return s.listFn(ctx)
	}
	return nil, nil
}

func TestIntegration_MonitorDLQDepth_WithFailedRuns(t *testing.T) {
	ctx := context.Background()
	called := atomic.Bool{}
	ms := &dlqStore{
		listFn: func(_ context.Context) ([]store.DLQJobDepth, error) {
			called.Store(true)
			return []store.DLQJobDepth{
				{JobID: testutil.ID("job-dlq-1"), WebhookURL: "https://example.com", DLQCount: 5, DLQAlertThreshold: 3},
			}, nil
		},
	}

	r := scheduler.NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil)
	r.ReapOnce(ctx)
	require.True(t, called.Load())
}

func TestIntegration_MonitorDLQDepth_Empty(t *testing.T) {
	ctx := context.Background()
	ms := &dlqStore{
		listFn: func(_ context.Context) ([]store.DLQJobDepth, error) {
			return nil, nil
		},
	}

	r := scheduler.NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil)
	r.ReapOnce(ctx)
}

func TestIntegration_MonitorDLQDepth_StoreError(t *testing.T) {
	ctx := context.Background()
	ms := &dlqStore{
		listFn: func(_ context.Context) ([]store.DLQJobDepth, error) {
			return nil, errSimulated
		},
	}

	r := scheduler.NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil)
	r.ReapOnce(ctx)
}

// 3. reapOrphanedStepRuns

// reconciliationStore answers the orphaned step and webhook queries.
type reconciliationStore struct {
	baseReaperStore
	listOrphansFn   func(ctx context.Context) ([]store.OrphanedStepRun, error)
	resetWebhooksFn func(ctx context.Context) (int64, error)
}

// GetRun returns the terminal job run an orphaned step is waiting on, in the
// status the orphan row reports.
func (s *reconciliationStore) GetRun(ctx context.Context, id string) (*domain.JobRun, error) {
	orphans, _ := s.ListOrphanedStepRuns(ctx)
	for _, o := range orphans {
		if o.JobRunID == id {
			return &domain.JobRun{ID: id, Status: o.JobStatus, WorkflowStepRunID: o.StepRunID}, nil
		}
	}
	return nil, nil
}

func (s *reconciliationStore) ListOrphanedStepRuns(ctx context.Context) ([]store.OrphanedStepRun, error) {
	if s.listOrphansFn != nil {
		return s.listOrphansFn(ctx)
	}
	return nil, nil
}

func (s *reconciliationStore) ResetStuckWebhookDeliveries(ctx context.Context) (int64, error) {
	if s.resetWebhooksFn != nil {
		return s.resetWebhooksFn(ctx)
	}
	return 0, nil
}

func TestIntegration_ReapOrphanedStepRuns_CompletedParent(t *testing.T) {
	ctx := context.Background()
	var completedCalls atomic.Int32
	wfCallback := &intMockWorkflowCallback{
		onJobRunTerminalFn: func(_ context.Context, run *domain.JobRun) error {
			assert.Equal(t, testutil.ID("jr-1"), run.ID)
			assert.Equal(t, domain.RunStateCompleted, run.Status)
			completedCalls.Add(1)
			return nil
		},
	}

	ms := &reconciliationStore{
		listOrphansFn: func(_ context.Context) ([]store.OrphanedStepRun, error) {
			return []store.OrphanedStepRun{
				{
					StepRunID:     testutil.ID("sr-1"),
					StepRef:       "step-a",
					WorkflowRunID: testutil.ID("wfr-1"),
					JobRunID:      testutil.ID("jr-1"),
					JobStatus:     domain.RunStateCompleted,
				},
			}, nil
		},
	}

	r := scheduler.NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, wfCallback)
	r.ReapOnce(ctx)
	require.EqualValues(t, 1, completedCalls.
		Load())
}

func TestIntegration_ReapOrphanedStepRuns_FailedParent(t *testing.T) {
	ctx := context.Background()
	var failedCalls atomic.Int32
	wfCallback := &intMockWorkflowCallback{
		onJobRunTerminalFn: func(_ context.Context, run *domain.JobRun) error {
			assert.Equal(t, testutil.ID("jr-2"), run.ID)
			assert.Equal(t, domain.RunStateFailed, run.Status)
			failedCalls.Add(1)
			return nil
		},
	}

	ms := &reconciliationStore{
		listOrphansFn: func(_ context.Context) ([]store.OrphanedStepRun, error) {
			return []store.OrphanedStepRun{
				{
					StepRunID:     testutil.ID("sr-2"),
					StepRef:       "step-b",
					WorkflowRunID: testutil.ID("wfr-2"),
					JobRunID:      testutil.ID("jr-2"),
					JobStatus:     domain.RunStateFailed,
				},
			}, nil
		},
	}

	r := scheduler.NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, wfCallback)
	r.ReapOnce(ctx)
	require.EqualValues(t, 1, failedCalls.
		Load())
}

func TestIntegration_ReapOrphanedStepRuns_NoOrphans(t *testing.T) {
	ctx := context.Background()
	ms := &reconciliationStore{
		listOrphansFn: func(_ context.Context) ([]store.OrphanedStepRun, error) {
			return nil, nil
		},
	}

	r := scheduler.NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil)
	// No orphans means no callback invocations and no panic.
	r.ReapOnce(ctx)
}

// 4. reapStuckWebhookDeliveries

func TestIntegration_ReapStuckWebhookDeliveries_ResetsStuck(t *testing.T) {
	ctx := context.Background()
	var resetCount atomic.Int64
	ms := &reconciliationStore{
		resetWebhooksFn: func(_ context.Context) (int64, error) {
			resetCount.Add(3)
			return 3, nil
		},
	}

	r := scheduler.NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil)
	r.ReapOnce(ctx)
	require.EqualValues(t, 3, resetCount.
		Load(),
	)
}

func TestIntegration_ReapStuckWebhookDeliveries_NoneStuck(t *testing.T) {
	ctx := context.Background()
	ms := &reconciliationStore{
		resetWebhooksFn: func(_ context.Context) (int64, error) {
			return 0, nil
		},
	}

	r := scheduler.NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil)
	r.ReapOnce(ctx)
}

func TestIntegration_ReapStuckWebhookDeliveries_StoreError(t *testing.T) {
	ctx := context.Background()
	ms := &reconciliationStore{
		resetWebhooksFn: func(_ context.Context) (int64, error) {
			return 0, errSimulated
		},
	}

	r := scheduler.NewReaper(ms, time.Second, 5*time.Minute, 0, 0, false, nil)
	// Should log the error, not crash.
	r.ReapOnce(ctx)
}

// 5. StatsAggregator.Run

// intMockStatsStore implements scheduler.StatsAggregatorStore.
type intMockStatsStore struct {
	aggregateCalls     atomic.Int32
	aggregateCostCalls atomic.Int32
}

func (s *intMockStatsStore) AggregateHourlyStats(_ context.Context, _ time.Time) error {
	s.aggregateCalls.Add(1)
	return nil
}

func (s *intMockStatsStore) AggregateCostStatsHourly(_ context.Context, _ time.Time) error {
	s.aggregateCostCalls.Add(1)
	return nil
}

func TestIntegration_StatsAggregator_ContextCancellation(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	ms := &intMockStatsStore{}
	agg := scheduler.NewStatsAggregator(ms)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	concWG.Go(func() {
		agg.Job().Run(ctx)
		close(done)
	})

	// Cancel immediately -- the aggregator should exit without crashing.
	cancel()

	select {
	case <-done:
		// success
	case <-time.After(5 * time.Second):
		require.Fail(t, "StatsAggregator.Run did not exit after context cancellation")
	}
}

// 6. recordCronDrift

func TestIntegration_CronFireDueWithoutMetrics(t *testing.T) {
	ctx := context.Background()
	st := intTestStore(t)
	intTestClean(t, ctx)
	q := intTestQueue(t)

	_ = intCreateJob(t, ctx, st, testutil.ID("proj-drift"), func(j *domain.Job) {
		j.Cron = "* * * * *"
	})

	cs := scheduler.NewCronScheduler(st, q, nil)
	_, err := cs.FireDue(ctx)
	require.NoError(t, err)
}

// Shared helpers and mocks

var errSimulated = errSentinel("simulated store error")

type errSentinel string

func (e errSentinel) Error() string { return string(e) }

// intMockWorkflowCallback implements scheduler.WorkflowCallback for tests.
type intMockWorkflowCallback struct {
	onJobRunTerminalFn func(ctx context.Context, run *domain.JobRun) error
	onEventReceivedFn  func(ctx context.Context, trigger *domain.EventTrigger) error
	onStepCompletedFn  func(ctx context.Context, workflowRunID string, stepRunID string)
	onStepFailedFn     func(ctx context.Context, workflowRunID string, stepRunID string)
	resumeWorkflowFn   func(ctx context.Context, workflowRunID string) error
	approveStepFn      func(ctx context.Context, workflowRunID, stepRef, approver string) error
	endRunsFn          func(ctx context.Context, scope store.ProjectScope, ids []string, end domain.WorkflowRunEnd) ([]string, error)
}

func (m *intMockWorkflowCallback) EndRuns(ctx context.Context, scope store.ProjectScope, ids []string, end domain.WorkflowRunEnd) ([]string, error) {
	if m.endRunsFn != nil {
		return m.endRunsFn(ctx, scope, ids, end)
	}
	return ids, nil
}

func (m *intMockWorkflowCallback) OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error {
	if m.onJobRunTerminalFn != nil {
		return m.onJobRunTerminalFn(ctx, run)
	}
	return nil
}

func (m *intMockWorkflowCallback) OnJobRunsTerminal(ctx context.Context, runs []*domain.JobRun) error {
	errs := make([]error, 0, len(runs))
	for _, run := range runs {
		errs = append(errs, m.OnJobRunTerminal(ctx, run))
	}
	return errors.Join(errs...)
}

func (m *intMockWorkflowCallback) ReconcileWorkflowRun(context.Context, string) error { return nil }

func (m *intMockWorkflowCallback) OnEventReceived(ctx context.Context, trigger *domain.EventTrigger) error {
	if m.onEventReceivedFn != nil {
		return m.onEventReceivedFn(ctx, trigger)
	}
	return nil
}

func (m *intMockWorkflowCallback) OnStepCompleted(ctx context.Context, workflowRunID string, stepRunID string) {
	if m.onStepCompletedFn != nil {
		m.onStepCompletedFn(ctx, workflowRunID, stepRunID)
	}
}

func (m *intMockWorkflowCallback) OnStepFailed(ctx context.Context, workflowRunID string, stepRunID string) {
	if m.onStepFailedFn != nil {
		m.onStepFailedFn(ctx, workflowRunID, stepRunID)
	}
}

func (m *intMockWorkflowCallback) ResumeWorkflowRun(ctx context.Context, workflowRunID string) error {
	if m.resumeWorkflowFn != nil {
		return m.resumeWorkflowFn(ctx, workflowRunID)
	}
	return nil
}

func (m *intMockWorkflowCallback) ApproveStep(ctx context.Context, workflowRunID, stepRef, approver string) error {
	if m.approveStepFn != nil {
		return m.approveStepFn(ctx, workflowRunID, stepRef, approver)
	}
	return nil
}
