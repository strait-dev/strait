//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

type lockedTestBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedTestBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedTestBuffer) Contains(substr string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Contains(b.buf.Bytes(), []byte(substr))
}

type mockSchedulerStore struct {
	cron   *mockCronStore
	poller *mockPollerStore
	reaper *mockReaperStore
	index  *mockIndexMaintenanceStore
}

func (m *mockSchedulerStore) TakeDueSchedules(ctx context.Context, system store.SystemScope, limit int) (store.DueSchedules, error) {
	return m.cron.TakeDueSchedules(ctx, system, limit)
}

func (m *mockSchedulerStore) TakeSchedules(ctx context.Context, system store.SystemScope, keys []store.ScheduleKey) (store.DueSchedules, error) {
	return m.cron.TakeSchedules(ctx, system, keys)
}

func (m *mockSchedulerStore) MoveSchedules(ctx context.Context, moves []store.ScheduleMove) error {
	return m.cron.MoveSchedules(ctx, moves)
}

func (m *mockSchedulerStore) NextScheduleDelay(ctx context.Context) (time.Duration, bool, error) {
	return m.cron.NextScheduleDelay(ctx)
}

func (m *mockSchedulerStore) ListPipelineRunsReplacedByCronFire(context.Context, store.ProjectScope, string, string) ([]string, error) {
	return nil, nil
}

func (m *mockSchedulerStore) CountRunningPipelineRuns(ctx context.Context, pipelineID string) (int, error) {
	return m.cron.CountRunningPipelineRuns(ctx, pipelineID)
}

func (m *mockSchedulerStore) CountActiveRunsForJob(ctx context.Context, jobID string) (int, error) {
	return m.cron.CountActiveRunsForJob(ctx, jobID)
}

func (m *mockSchedulerStore) CancelRunsReplacedByCronFire(ctx context.Context, jobID, replacementRunID, reason string) ([]store.CanceledRun, error) {
	return m.cron.CancelRunsReplacedByCronFire(ctx, jobID, replacementRunID, reason)
}

func (m *mockSchedulerStore) TakeDueScheduleShard(
	ctx context.Context, system store.SystemScope, limit, shard, shards int,
) (store.DueSchedules, error) {
	return m.cron.TakeDueScheduleShard(ctx, system, limit, shard, shards)
}

func (m *mockSchedulerStore) ClaimCronFires(ctx context.Context, claims []store.CronFireClaim) (map[string]bool, error) {
	return m.cron.ClaimCronFires(ctx, claims)
}

func (m *mockSchedulerStore) ScheduleProjectLimits(
	ctx context.Context, system store.SystemScope, projectIDs []string,
) (map[string]*store.ProjectQuota, error) {
	return m.cron.ScheduleProjectLimits(ctx, system, projectIDs)
}

func (m *mockSchedulerStore) CountRunsByProjects(
	ctx context.Context, system store.SystemScope, projectIDs []string,
) (map[string]store.ProjectRunCounts, error) {
	return m.cron.CountRunsByProjects(ctx, system, projectIDs)
}

func (m *mockSchedulerStore) CountRunsForJobsSince(
	ctx context.Context, system store.SystemScope, windows []store.JobWindow,
) (map[string]int, error) {
	return m.cron.CountRunsForJobsSince(ctx, system, windows)
}

func (m *mockSchedulerStore) CountActiveRunsForJobs(
	ctx context.Context, system store.SystemScope, jobIDs, excludeRunIDs []string,
) (map[string]int, error) {
	return m.cron.CountActiveRunsForJobs(ctx, system, jobIDs, excludeRunIDs)
}

func (m *mockSchedulerStore) KeepCronFire(ctx context.Context, projectID, key string, ttl time.Duration) error {
	return m.cron.KeepCronFire(ctx, projectID, key, ttl)
}

func (m *mockSchedulerStore) CronPipelineRunExists(ctx context.Context, projectID, pipelineID, key string) (bool, error) {
	return m.cron.CronPipelineRunExists(ctx, projectID, pipelineID, key)
}

func (m *mockSchedulerStore) CronFireKept(ctx context.Context, projectID, key string, lease time.Duration) (bool, error) {
	return m.cron.CronFireKept(ctx, projectID, key, lease)
}

func (m *mockSchedulerStore) TryAcquireCronFire(ctx context.Context, projectID, key string, ttl time.Duration) (bool, error) {
	return m.cron.TryAcquireCronFire(ctx, projectID, key, ttl)
}

func (m *mockSchedulerStore) DeletePipelineRunsFinishedBefore(ctx context.Context, before time.Time, limit int) (int64, error) {
	return m.reaper.DeletePipelineRunsFinishedBefore(ctx, before, limit)
}

func (m *mockSchedulerStore) ActivateDueRuns(ctx context.Context, limit int) (int64, error) {
	return m.poller.ActivateDueRuns(ctx, limit)
}

func (m *mockSchedulerStore) NextRunDelay(ctx context.Context) (time.Duration, bool, error) {
	return m.poller.NextRunDelay(ctx)
}

func (m *mockSchedulerStore) ListStaleRuns(ctx context.Context, threshold time.Duration) ([]domain.JobRun, error) {
	return m.reaper.ListStaleRuns(ctx, threshold)
}

func (m *mockSchedulerStore) ListExpiredRuns(ctx context.Context) ([]domain.JobRun, error) {
	return m.reaper.ListExpiredRuns(ctx)
}

func (m *mockSchedulerStore) ListStepRunsByPipelineRun(ctx context.Context, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error) {
	return m.reaper.ListStepRunsByPipelineRun(ctx, pipelineRunID, limit, cursor)
}

func (m *mockSchedulerStore) UpdatePipelineRunStatusScoped(ctx context.Context, scope store.ProjectScope, id string, from, to domain.PipelineRunStatus, fields map[string]any) error {
	return m.reaper.UpdatePipelineRunStatusScoped(ctx, scope, id, from, to, fields)
}

func (m *mockSchedulerStore) UpdateStepRunStatus(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any) error {
	return m.reaper.UpdateStepRunStatus(ctx, id, status, fields)
}

func (m *mockSchedulerStore) GetRun(ctx context.Context, id string) (*domain.JobRun, error) {
	return m.reaper.GetRun(ctx, id)
}

func (m *mockSchedulerStore) GetStepRunByPipelineRunAndRef(ctx context.Context, pipelineRunID, stepRef string) (*domain.PipelineStepRun, error) {
	return m.reaper.GetStepRunByPipelineRunAndRef(ctx, pipelineRunID, stepRef)
}

func (m *mockSchedulerStore) UpdatePipelineStepApproval(ctx context.Context, id, status, approvedBy string, approvedAt *time.Time, errMsg string) error {
	return m.reaper.UpdatePipelineStepApproval(ctx, id, status, approvedBy, approvedAt, errMsg)
}

func (m *mockSchedulerStore) UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error {
	return m.reaper.UpdateRunStatus(ctx, id, from, to, fields)
}

func (m *mockSchedulerStore) MoveRuns(ctx context.Context, moves []store.RunMove) ([]error, error) {
	return m.reaper.MoveRuns(ctx, moves)
}

func (m *mockSchedulerStore) GetJobsByIDs(_ context.Context, _ store.SystemScope, ids []string) (map[string]*domain.Job, error) {
	return make(map[string]*domain.Job, len(ids)), nil
}

func (m *mockSchedulerStore) UpdateEventTriggerStatus(ctx context.Context, id, status string, responsePayload json.RawMessage, receivedAt *time.Time, errMsg string) error {
	return m.reaper.UpdateEventTriggerStatus(ctx, id, status, responsePayload, receivedAt, errMsg)
}

func (m *mockSchedulerStore) UpdateEventTriggerStatusFrom(ctx context.Context, id, from, status string, responsePayload json.RawMessage, receivedAt *time.Time, errMsg string) error {
	return m.reaper.UpdateEventTriggerStatusFrom(ctx, id, from, status, responsePayload, receivedAt, errMsg)
}

func (m *mockSchedulerStore) ListReceivedEventTriggersWithStaleSteps(ctx context.Context) ([]domain.EventTrigger, error) {
	return m.reaper.ListReceivedEventTriggersWithStaleSteps(ctx)
}

func (m *mockSchedulerStore) DeleteEventTriggersFinishedBefore(ctx context.Context, before time.Time, limit int) (int64, error) {
	return m.reaper.DeleteEventTriggersFinishedBefore(ctx, before, limit)
}

func (m *mockSchedulerStore) ListDLQDepthByJob(ctx context.Context) ([]store.DLQJobDepth, error) {
	return m.reaper.ListDLQDepthByJob(ctx)
}

func (m *mockSchedulerStore) DatabaseTime(ctx context.Context) (time.Time, error) {
	return m.reaper.DatabaseTime(ctx)
}

func (m *mockSchedulerStore) ReindexIndexConcurrently(ctx context.Context, indexName string) error {
	if m.index == nil {
		return nil
	}
	return m.index.ReindexIndexConcurrently(ctx, indexName)
}

func (m *mockSchedulerStore) CancelNonTerminalStepRuns(ctx context.Context, pipelineRunID string, finishedAt time.Time, reason string) (int64, error) {
	return m.reaper.CancelNonTerminalStepRuns(ctx, pipelineRunID, finishedAt, reason)
}

func (m *mockSchedulerStore) CancelJobRunsByPipelineRun(ctx context.Context, pipelineRunID string, finishedAt time.Time, reason string) (int64, error) {
	return m.reaper.CancelJobRunsByPipelineRun(ctx, pipelineRunID, finishedAt, reason)
}

// DebounceStore methods (no-op for tests).
func (m *mockSchedulerStore) ListDueDebouncePending(context.Context, store.HeldDebounces) ([]domain.DebouncePending, error) {
	return nil, nil
}

func (m *mockSchedulerStore) WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error {
	return fn(ctx, nil)
}

func (m *mockSchedulerStore) ClaimDueDebouncePendingInTx(context.Context, store.DBTX, string) (*domain.DebouncePending, bool, error) {
	return nil, false, nil
}

func (m *mockSchedulerStore) CompleteDebouncePendingInTx(context.Context, store.DBTX, string, time.Time) (bool, error) {
	return false, nil
}

func (m *mockSchedulerStore) DrainBatchBufferInTx(context.Context, store.DBTX, string, string, int) ([]domain.BatchBufferItem, error) {
	return nil, nil
}

func (m *mockSchedulerStore) RescheduleDebouncePending(_ context.Context, _ string, _, _ time.Time) (bool, error) {
	return false, nil
}

func (m *mockSchedulerStore) GetJob(_ context.Context, _ string) (*domain.Job, error) {
	return nil, nil
}

func (m *mockSchedulerStore) GetJobScoped(_ context.Context, _ store.TenantScope, _ string) (*domain.Job, error) {
	return nil, nil
}

func (m *mockSchedulerStore) GetRunScoped(ctx context.Context, _ store.TenantScope, id string) (*domain.JobRun, error) {
	return m.reaper.GetRun(ctx, id)
}

func (m *mockSchedulerStore) GetProjectQuota(context.Context, store.ProjectScope) (*store.ProjectQuota, error) {
	return nil, nil
}

func (m *mockSchedulerStore) CountProjectQueuedRuns(context.Context, string) (int, error) {
	return 0, nil
}

func (m *mockSchedulerStore) CountProjectActiveRuns(context.Context, string) (int, error) {
	return 0, nil
}

func (m *mockSchedulerStore) CountRunsForJobSince(context.Context, string, time.Time) (int, error) {
	return 0, nil
}

func (m *mockSchedulerStore) SumProjectDailyCostMicrousd(context.Context, string, string) (int64, error) {
	return 0, nil
}

func (m *mockSchedulerStore) TryAdvisoryLock(_ context.Context, _ int64) (bool, error) {
	return false, nil
}
func (m *mockSchedulerStore) ReleaseAdvisoryLock(_ context.Context, _ int64) error { return nil }

// BatchStore methods (no-op for tests).
func (m *mockSchedulerStore) ListFlushableBatches(context.Context, store.HeldBatches) ([]store.FlushableBatch, error) {
	return nil, nil
}

// StatsAggregatorStore methods (no-op for tests).
func (m *mockSchedulerStore) AggregateHourlyStats(_ context.Context, _ time.Time) error {
	return nil
}

func (m *mockSchedulerStore) AggregateCostStatsHourly(_ context.Context, _ time.Time) error {
	return nil
}

// CostEstimateRefresherStore methods (no-op for tests).
func (m *mockSchedulerStore) ListActiveJobIDs(_ context.Context) ([]string, error) {
	return nil, nil
}
func (m *mockSchedulerStore) UpsertJobCostEstimate(_ context.Context, _ string) error { return nil }
func (m *mockSchedulerStore) ListStalledPipelineRuns(_ context.Context, _ time.Duration) ([]domain.PipelineRun, error) {
	return nil, nil
}

func (m *mockSchedulerStore) ListAuditEventsDeadletter(_ context.Context, _ int) ([]domain.AuditEvent, []string, error) {
	return nil, nil, nil
}

func (m *mockSchedulerStore) AppendAuditEvents(context.Context, ...*domain.AuditEvent) error {
	return nil
}

func (m *mockSchedulerStore) DeleteAuditEventDeadletter(_ context.Context, _, _ string) error {
	return nil
}

func (m *mockSchedulerStore) ListAuditEventsDeadletterWithAttempts(_ context.Context, _ int) ([]domain.AuditEvent, []string, []store.AuditDeadletterAttemptInfo, error) {
	return nil, nil, nil, nil
}

func (m *mockSchedulerStore) IncrementAuditDeadletterAttempt(_ context.Context, _ string) error {
	return nil
}

func (m *mockSchedulerStore) MarkAuditDeadletterReclaimed(_ context.Context, _, _ string) error {
	return nil
}

func (m *mockSchedulerStore) ReplayAuditEventDeadletter(_ context.Context, _, _, _ string) (*domain.AuditEvent, bool, error) {
	return nil, false, nil
}

func (m *mockSchedulerStore) DeleteAuditDeadletterOlderThan(_ context.Context, _ time.Time) (map[string]int64, error) {
	return nil, nil
}

func (m *mockSchedulerStore) ArchiveConsumedOutboxBatch(_ context.Context, _ time.Duration, _ int) (int64, error) {
	return 0, nil
}

func (m *mockSchedulerStore) DeleteOutboxHistoryPastRetention(_ context.Context, _ time.Time, _ int) (int64, error) {
	return 0, nil
}

func (m *mockSchedulerStore) PurgeQuarantinedOutboxOlderThan(_ context.Context, _ time.Time, _ int) (int64, error) {
	return 0, nil
}

func testSchedulerConfig() *config.Config {
	return &config.Config{
		PollerInterval:           100 * time.Millisecond,
		ReaperInterval:           100 * time.Millisecond,
		StaleThreshold:           30 * time.Second,
		IndexMaintenanceInterval: time.Hour,
	}
}

func TestScheduler_New(t *testing.T) {
	t.Parallel()
	st := &mockSchedulerStore{
		cron:   &mockCronStore{},
		poller: &mockPollerStore{},
		reaper: &mockReaperStore{},
		index:  &mockIndexMaintenanceStore{},
	}

	s := New(context.Background(), testSchedulerConfig(), st, &mockQueue{}, nil, nil)
	require.NotNil(t, s)
}

// What is due at a time runs on the timer path, and nothing else moves there.
func TestWithTimerPathMovesOnlyTheTimeBoundLoops(t *testing.T) {
	t.Parallel()

	newStore := func() *mockSchedulerStore {
		return &mockSchedulerStore{
			cron: &mockCronStore{}, poller: &mockPollerStore{}, reaper: &mockReaperStore{}, index: &mockIndexMaintenanceStore{},
		}
	}
	background, timer := newStore(), newStore()
	backgroundQueue, timerQueue := &mockQueue{}, &mockQueue{}

	s := New(context.Background(), testSchedulerConfig(), background, backgroundQueue, nil, nil,
		WithTimerPath(TimerPath{Store: timer, Queue: timerQueue}))

	t.Run("DB-108 the schedule leader and the release of scheduled runs use the timer path", func(t *testing.T) {
		t.Parallel()
		assert.Same(t, timer, s.cron.store)
		assert.Same(t, timerQueue, s.cron.queue)
		assert.Same(t, timer, s.poller.store)
	})
	t.Run("DB-108 the other loops keep the background path", func(t *testing.T) {
		t.Parallel()
		assert.Same(t, background, s.reaper.store)
		assert.Same(t, background, s.debouncePoller.store)
		assert.Same(t, backgroundQueue, s.debouncePoller.queue)
	})
}

func TestScheduler_Components_RegistersRequiredLoops(t *testing.T) {
	t.Parallel()

	st := &mockSchedulerStore{
		cron:   &mockCronStore{},
		poller: &mockPollerStore{},
		reaper: &mockReaperStore{},
		index:  &mockIndexMaintenanceStore{},
	}
	s := New(context.Background(), testSchedulerConfig(), st, &mockQueue{}, nil, nil)

	components := s.components()
	names := schedulerComponentNames(components)
	required := []string{
		"cron_leader",
		"poller",
		"reaper",
		"index_maintainer",
		"debounce_poller",
		"batch_flusher",
		"stats_aggregator",
	}
	for _, name := range required {
		require.True(t, names[name])
	}
	for i, name := range required {
		require.Equal(t, name,
			components[i].
				name)
	}
}

func TestScheduler_Components_SkipsUnsetOptionalLoops(t *testing.T) {
	t.Parallel()

	st := &mockSchedulerStore{
		cron:   &mockCronStore{},
		poller: &mockPollerStore{},
		reaper: &mockReaperStore{},
		index:  &mockIndexMaintenanceStore{},
	}
	s := New(context.Background(), testSchedulerConfig(), st, &mockQueue{}, nil, nil)

	names := schedulerComponentNames(s.components())
	for _, name := range []string{
		"usage_flusher",
		"slo_evaluator",
		"concurrent_reconciler",
		"heartbeat_gc",
	} {
		require.False(t, names[name])
	}
}

func TestScheduler_DefaultSLOEvaluatorInterval(t *testing.T) {
	t.Parallel()

	require.Equal(t, 5*time.Minute, defaultSLOEvaluatorInterval)
}

func TestScheduler_TrackComponents_SkipsInvalidComponents(t *testing.T) {
	t.Parallel()

	s := &Scheduler{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ran := make(chan string, 1)
	s.trackComponents(ctx, []schedulerComponent{
		{},
		{name: "missing_run"},
		{run: func(context.Context) {}},
		{
			name: "valid",
			run: func(ctx context.Context) {
				ran <- "valid"
				<-ctx.Done()
			},
		},
	})

	select {
	case got := <-ran:
		if got != "valid" {
			require.Failf(t, "test failure",

				"unexpected component ran: %s", got)
		}
	case <-time.After(time.Second):
		require.Fail(t, "valid component did not run")
	}

	cancel()
	require.Zero(t, s.tracker.stop(context.Background(), time.Second), "tracked component did not stop")
}

func schedulerComponentNames(components []schedulerComponent) map[string]bool {
	names := make(map[string]bool, len(components))
	for _, component := range components {
		names[component.name] = true
	}
	return names
}

func TestWithSLOEvaluator_WiresSchedulerComponent(t *testing.T) {
	t.Parallel()

	evaluator := &SLOEvaluator{}
	s := &Scheduler{}

	WithSLOEvaluator(evaluator)(s)
	require.Equal(t, evaluator,
		s.sloEvaluator,
	)
}

func TestScheduler_Start_Success(t *testing.T) {
	t.Parallel()
	st := &mockSchedulerStore{
		cron: &mockCronStore{
			listCronJobsFn: func(context.Context) ([]domain.Job, error) { return []domain.Job{}, nil },
		},
		poller: &mockPollerStore{},
		reaper: &mockReaperStore{},
		index:  &mockIndexMaintenanceStore{},
	}

	s := New(context.Background(), testSchedulerConfig(), st, &mockQueue{}, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t,
		s.Start(ctx))

	cancel()
	s.Stop()
}

func TestScheduler_Stop(t *testing.T) {
	t.Parallel()
	st := &mockSchedulerStore{
		cron: &mockCronStore{
			listCronJobsFn: func(context.Context) ([]domain.Job, error) { return []domain.Job{}, nil },
		},
		poller: &mockPollerStore{},
		reaper: &mockReaperStore{},
		index:  &mockIndexMaintenanceStore{},
	}

	s := New(context.Background(), testSchedulerConfig(), st, &mockQueue{}, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t,
		s.Start(ctx))

	cancel()
	s.Stop()
}

func TestScheduler_Stop_CompletesWithinTimeout(t *testing.T) {
	concWG := tasks.New(t)
	defer concWG.Wait()
	t.Parallel()
	st := &mockSchedulerStore{
		cron: &mockCronStore{
			listCronJobsFn: func(context.Context) ([]domain.Job, error) { return []domain.Job{}, nil },
		},
		poller: &mockPollerStore{},
		reaper: &mockReaperStore{},
		index:  &mockIndexMaintenanceStore{},
	}

	s := New(context.Background(), testSchedulerConfig(), st, &mockQueue{}, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t,
		s.Start(ctx))

	cancel()

	done := make(chan struct{})
	concWG.Go(func() {
		s.Stop()
		close(done)
	})

	select {
	case <-done:
		// Stop completed without deadlock.
	case <-time.After(10 * time.Second):
		require.Fail(t, "Scheduler.Stop() did not complete within 10s, possible deadlock")
	}
}

func TestScheduler_Stop_CalledTwice_NoPanic(t *testing.T) {
	t.Parallel()
	st := &mockSchedulerStore{
		cron: &mockCronStore{
			listCronJobsFn: func(context.Context) ([]domain.Job, error) { return []domain.Job{}, nil },
		},
		poller: &mockPollerStore{},
		reaper: &mockReaperStore{},
		index:  &mockIndexMaintenanceStore{},
	}

	s := New(context.Background(), testSchedulerConfig(), st, &mockQueue{}, nil, nil)
	ctx, cancel := context.WithCancel(context.Background())
	require.NoError(t,
		s.Start(ctx))

	cancel()
	s.Stop()
	// Second Stop should not panic.
	s.Stop()
}

func (m *mockSchedulerStore) ResumeFromReceivedWait(context.Context, string, string) (bool, error) {
	return false, nil
}

func (*mockSchedulerStore) PurgeDeadAPIKeys(context.Context, time.Time, int) (int64, error) {
	return 0, nil
}

func (*mockSchedulerStore) DeleteAuditDeadletterOlderThanWithAudit(context.Context, time.Time, int) (map[string]int64, error) {
	return nil, nil
}

func (*mockSchedulerStore) ListOrphanedStepRuns(context.Context) ([]store.OrphanedStepRun, error) {
	return nil, nil
}

func (*mockSchedulerStore) ResetStuckWebhookDeliveries(context.Context) (int64, error) {
	return 0, nil
}

func (*mockSchedulerStore) ScheduleStepRepairs(context.Context, time.Duration, int) (int64, error) {
	return 0, nil
}

func (*mockSchedulerStore) ListWaitingStepRunsWithoutWait(
	context.Context, time.Duration, int,
) ([]store.ApprovalStepMissingApproval, error) {
	return nil, nil
}

func (*mockSchedulerStore) ReopenWaitingStepRun(context.Context, string) (bool, error) {
	return false, nil
}

func (*mockSchedulerStore) ListQueueDepthByJob(context.Context) ([]store.QueueJobDepth, error) {
	return nil, nil
}

func (*mockSchedulerStore) ListAPIKeysDueRotation(context.Context) ([]domain.APIKey, error) {
	return nil, nil
}

func (*mockSchedulerStore) StartAPIKeyRotation(context.Context, store.ProjectScope, string, *domain.APIKey) error {
	return nil
}

func (*mockSchedulerStore) FinishAPIKeyRotation(context.Context, store.ProjectScope, string, string, time.Time, domain.AuditEvent) error {
	return nil
}

func (*mockSchedulerStore) AbandonAPIKeyRotation(context.Context, store.ProjectScope, string, string) error {
	return nil
}

func (*mockSchedulerStore) DisableAPIKeyAutoRotation(context.Context, string) error {
	return nil
}

func (*mockSchedulerStore) ListApprovalsPastReminderPoint(context.Context) ([]domain.PipelineStepApproval, error) {
	return nil, nil
}

func (*mockSchedulerStore) ListEnabledNotificationChannels(context.Context, string) ([]domain.NotificationChannel, error) {
	return nil, nil
}

func (*mockSchedulerStore) ListEnabledNotificationChannelsByProjectIDs(
	context.Context, []string,
) (map[string][]domain.NotificationChannel, error) {
	return nil, nil
}

func (*mockSchedulerStore) CreateNotificationDelivery(context.Context, *domain.NotificationDelivery) error {
	return nil
}

func (*mockSchedulerStore) GetPipelineRun(context.Context, string) (*domain.PipelineRun, error) {
	return nil, nil
}

func (m *mockSchedulerStore) ListRetrySettingsOfSteps(ctx context.Context, system store.SystemScope, stepRunIDs []string) (map[string]*domain.PipelineStep, error) {
	return m.reaper.ListRetrySettingsOfSteps(ctx, system, stepRunIDs)
}
