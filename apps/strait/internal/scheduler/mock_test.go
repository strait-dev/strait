//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package scheduler

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

var _ queue.Queue = (*mockQueue)(nil)

// mockPollerStore implements PollerStore for testing.
type mockPollerStore struct {
	activateDueRunsFn func(ctx context.Context, limit int) (int64, error)
	nextRunDelayFn    func(ctx context.Context) (time.Duration, bool, error)
}

func (m *mockPollerStore) NextRunDelay(ctx context.Context) (time.Duration, bool, error) {
	if m.nextRunDelayFn != nil {
		return m.nextRunDelayFn(ctx)
	}
	return 0, false, nil
}

func (m *mockPollerStore) ActivateDueRuns(ctx context.Context, limit int) (int64, error) {
	if m.activateDueRunsFn != nil {
		return m.activateDueRunsFn(ctx, limit)
	}
	return 0, nil
}

// mockReaperStore implements ReaperStore for testing.
type mockReaperStore struct {
	dbNow time.Time
	dbErr error

	listStaleRunsFn                           func(ctx context.Context, threshold time.Duration) ([]domain.JobRun, error)
	listExpiredRunsFn                         func(ctx context.Context) ([]domain.JobRun, error)
	listStalledWorkflowRunsFn                 func(ctx context.Context, threshold time.Duration) ([]domain.WorkflowRun, error)
	listStepRunsByWfRunFn                     func(ctx context.Context, workflowRunID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepRun, error)
	updateWorkflowRunStatusFn                 func(ctx context.Context, id string, from, to domain.WorkflowRunStatus, fields map[string]any) error
	updateStepRunStatusFn                     func(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any) error
	getRunFn                                  func(ctx context.Context, id string) (*domain.JobRun, error)
	getStepRunByRunAndRefFn                   func(ctx context.Context, workflowRunID, stepRef string) (*domain.WorkflowStepRun, error)
	updateWorkflowApprovalFn                  func(ctx context.Context, id string, status string, approvedBy string, approvedAt *time.Time, errMsg string) error
	updateRunStatusFn                         func(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error
	getJobFn                                  func(ctx context.Context, id string) (*domain.Job, error)
	resumeFromReceivedWaitFn                  func(ctx context.Context, triggerID, runID string) (bool, error)
	deleteOldWorkflowRunsFn                   func(ctx context.Context, before time.Time, limit int) (int64, error)
	updateEventTriggerStatusFn                func(ctx context.Context, id string, status string, responsePayload json.RawMessage, receivedAt *time.Time, errMsg string) error
	listReceivedEventTriggersWithStaleStepsFn func(ctx context.Context) ([]domain.EventTrigger, error)
	deleteOutboxHistoryFn                     func(context.Context, time.Time, int) (int64, error)
	purgeQuarantinedOutboxFn                  func(context.Context, time.Time, int) (int64, error)
	deleteEventTriggersFinishedBeforeFn       func(ctx context.Context, before time.Time, limit int) (int64, error)
	cancelNonTerminalStepRunsFn               func(ctx context.Context, workflowRunID string, finishedAt time.Time, reason string) (int64, error)
	cancelJobRunsByWorkflowRunFn              func(ctx context.Context, workflowRunID string, finishedAt time.Time, reason string) (int64, error)
}

type mockCronStore struct {
	listCronJobsFn           func(ctx context.Context) ([]domain.Job, error)
	listCronWorkflowsFn      func(ctx context.Context) ([]domain.Workflow, error)
	countRunningWfRunsFn     func(ctx context.Context, workflowID string) (int, error)
	countActiveRunsForJobFn  func(ctx context.Context, jobID string) (int, error)
	cancelReplacedFn         func(ctx context.Context, jobID, replacementRunID, reason string) ([]store.CanceledRun, error)
	getProjectQuotaFn        func(ctx context.Context, projectID string) (*store.ProjectQuota, error)
	countProjectQueuedRunsFn func(ctx context.Context, projectID string) (int, error)
	countProjectActiveRunsFn func(ctx context.Context, projectID string) (int, error)
	countRunsForJobSinceFn   func(ctx context.Context, jobID string, since time.Time) (int, error)
	sumProjectDailyCostFn    func(ctx context.Context, projectID string, timezone string) (int64, error)
	tryAcquireCronFireFn     func(ctx context.Context, projectID string, key string, ttl time.Duration) (bool, error)
	cronFireMu               sync.Mutex
	cronFireKeys             map[string]struct{}

	scheduleMu sync.Mutex
	schedules  map[store.ScheduleKey]*mockSchedule
	nowFn      func() time.Time
}

func (m *mockCronStore) ListCronJobs(ctx context.Context, _ store.SystemScope) ([]domain.Job, error) {
	if m.listCronJobsFn != nil {
		return m.listCronJobsFn(ctx)
	}
	return nil, nil
}

func (m *mockCronStore) ListCronWorkflows(ctx context.Context) ([]domain.Workflow, error) {
	if m.listCronWorkflowsFn != nil {
		return m.listCronWorkflowsFn(ctx)
	}
	return nil, nil
}

func (m *mockCronStore) CountRunningWorkflowRuns(ctx context.Context, workflowID string) (int, error) {
	if m.countRunningWfRunsFn != nil {
		return m.countRunningWfRunsFn(ctx, workflowID)
	}
	return 0, nil
}

func (m *mockCronStore) CountActiveRunsForJob(ctx context.Context, jobID string) (int, error) {
	if m.countActiveRunsForJobFn != nil {
		return m.countActiveRunsForJobFn(ctx, jobID)
	}
	return 0, nil
}

func (m *mockCronStore) CancelRunsReplacedByCronFire(ctx context.Context, jobID, replacementRunID, reason string) ([]store.CanceledRun, error) {
	if m.cancelReplacedFn != nil {
		return m.cancelReplacedFn(ctx, jobID, replacementRunID, reason)
	}
	return nil, nil
}

func (m *mockCronStore) WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error {
	return fn(ctx, nil)
}

func (m *mockCronStore) TakeDueScheduleShard(
	ctx context.Context, system store.SystemScope, limit, _, _ int,
) (store.DueSchedules, error) {
	return m.TakeDueSchedules(ctx, system, limit)
}

func (m *mockCronStore) ClaimCronFires(ctx context.Context, claims []store.CronFireClaim) (map[string]bool, error) {
	claimed := make(map[string]bool, len(claims))
	for _, c := range claims {
		ok, err := m.TryAcquireCronFire(ctx, c.ProjectID, c.Key, c.TTL)
		if err != nil {
			return nil, err
		}
		claimed[c.Key] = ok
	}
	return claimed, nil
}

func (m *mockCronStore) ScheduleProjectLimits(
	ctx context.Context, _ store.SystemScope, projectIDs []string,
) (map[string]*store.ProjectQuota, error) {
	quotas := make(map[string]*store.ProjectQuota, len(projectIDs))
	for _, id := range projectIDs {
		if m.getProjectQuotaFn == nil {
			continue
		}
		quota, err := m.getProjectQuotaFn(ctx, id)
		if err != nil {
			return nil, err
		}
		quotas[id] = quota
	}
	return quotas, nil
}

func (m *mockCronStore) CountRunsByProjects(
	ctx context.Context, _ store.SystemScope, projectIDs []string,
) (map[string]store.ProjectRunCounts, error) {
	counts := make(map[string]store.ProjectRunCounts, len(projectIDs))
	for _, id := range projectIDs {
		queued, err := m.CountProjectQueuedRuns(ctx, id)
		if err != nil {
			return nil, err
		}
		executing, err := m.CountProjectActiveRuns(ctx, id)
		if err != nil {
			return nil, err
		}
		counts[id] = store.ProjectRunCounts{Queued: queued, Executing: executing}
	}
	return counts, nil
}

func (m *mockCronStore) CountRunsForJobsSince(
	ctx context.Context, _ store.SystemScope, windows []store.JobWindow,
) (map[string]int, error) {
	counts := make(map[string]int, len(windows))
	for _, w := range windows {
		n, err := m.CountRunsForJobSince(ctx, w.JobID, time.Now().Add(-w.Window))
		if err != nil {
			return nil, err
		}
		counts[w.JobID] = n
	}
	return counts, nil
}

func (m *mockCronStore) CountActiveRunsForJobs(
	ctx context.Context, _ store.SystemScope, jobIDs, _ []string,
) (map[string]int, error) {
	counts := make(map[string]int, len(jobIDs))
	for _, id := range jobIDs {
		n, err := m.CountActiveRunsForJob(ctx, id)
		if err != nil {
			return nil, err
		}
		counts[id] = n
	}
	return counts, nil
}

func (m *mockCronStore) KeepCronFire(context.Context, string, string, time.Duration) error {
	return nil
}

func (m *mockCronStore) CronWorkflowRunExists(context.Context, string, string, string) (bool, error) {
	return false, nil
}

// CronFireKept reports a held claim as decided: nothing in this store replays.
func (m *mockCronStore) CronFireKept(context.Context, string, string, time.Duration) (bool, error) {
	return true, nil
}

func (m *mockCronStore) GetProjectQuota(ctx context.Context, scope store.ProjectScope) (*store.ProjectQuota, error) {
	projectID := scope.ProjectID()
	if m.getProjectQuotaFn != nil {
		return m.getProjectQuotaFn(ctx, projectID)
	}
	return nil, nil
}

func (m *mockCronStore) CountProjectQueuedRuns(ctx context.Context, projectID string) (int, error) {
	if m.countProjectQueuedRunsFn != nil {
		return m.countProjectQueuedRunsFn(ctx, projectID)
	}
	return 0, nil
}

func (m *mockCronStore) CountProjectActiveRuns(ctx context.Context, projectID string) (int, error) {
	if m.countProjectActiveRunsFn != nil {
		return m.countProjectActiveRunsFn(ctx, projectID)
	}
	return 0, nil
}

func (m *mockCronStore) CountRunsForJobSince(ctx context.Context, jobID string, since time.Time) (int, error) {
	if m.countRunsForJobSinceFn != nil {
		return m.countRunsForJobSinceFn(ctx, jobID, since)
	}
	return 0, nil
}

func (m *mockCronStore) SumProjectDailyCostMicrousd(ctx context.Context, projectID, timezone string) (int64, error) {
	if m.sumProjectDailyCostFn != nil {
		return m.sumProjectDailyCostFn(ctx, projectID, timezone)
	}
	return 0, nil
}

func (m *mockCronStore) TryAcquireCronFire(ctx context.Context, projectID, key string, ttl time.Duration) (bool, error) {
	if m.tryAcquireCronFireFn != nil {
		return m.tryAcquireCronFireFn(ctx, projectID, key, ttl)
	}
	m.cronFireMu.Lock()
	defer m.cronFireMu.Unlock()
	if m.cronFireKeys == nil {
		m.cronFireKeys = make(map[string]struct{})
	}
	scopedKey := projectID + "\x00" + key
	if _, ok := m.cronFireKeys[scopedKey]; ok {
		return false, nil
	}
	m.cronFireKeys[scopedKey] = struct{}{}
	return true, nil
}

type mockQueue struct {
	enqueueFn           func(ctx context.Context, run *domain.JobRun) error
	dequeueFn           func(ctx context.Context) (*domain.JobRun, error)
	dequeueNFn          func(ctx context.Context, n int) ([]domain.JobRun, error)
	dequeueNByProjectFn func(ctx context.Context, n int, projectID string) ([]domain.JobRun, error)
}

func (m *mockQueue) Enqueue(ctx context.Context, run *domain.JobRun) error {
	if m.enqueueFn != nil {
		return m.enqueueFn(ctx, run)
	}
	return nil
}

func (m *mockQueue) EnqueueInTx(ctx context.Context, _ store.DBTX, run *domain.JobRun) error {
	return m.Enqueue(ctx, run)
}

func (m *mockQueue) EnqueueAcceptedBatchInTx(ctx context.Context, _ store.DBTX, runs []*domain.JobRun) error {
	for _, run := range runs {
		if err := m.Enqueue(ctx, run); err != nil {
			return err
		}
	}
	return nil
}

func (m *mockQueue) CheckRunRoutes(context.Context, store.DBTX, []*domain.JobRun) error { return nil }

func (m *mockQueue) PrepareRoutes(context.Context, []string) error { return nil }

func (m *mockQueue) EnqueueBatch(_ context.Context, runs []*domain.JobRun) (int64, error) {
	return int64(len(runs)), nil
}

func (m *mockQueue) Dequeue(ctx context.Context) (*domain.JobRun, error) {
	if m.dequeueFn != nil {
		return m.dequeueFn(ctx)
	}
	return nil, nil
}

func (m *mockQueue) DequeueN(ctx context.Context, n int) ([]domain.JobRun, error) {
	if m.dequeueNFn != nil {
		return m.dequeueNFn(ctx, n)
	}
	return nil, nil
}

func (m *mockQueue) DequeueNByProject(ctx context.Context, n int, projectID string) ([]domain.JobRun, error) {
	if m.dequeueNByProjectFn != nil {
		return m.dequeueNByProjectFn(ctx, n, projectID)
	}
	return nil, nil
}

func (m *mockReaperStore) ListStaleRuns(ctx context.Context, threshold time.Duration) ([]domain.JobRun, error) {
	if m.listStaleRunsFn != nil {
		return m.listStaleRunsFn(ctx, threshold)
	}
	return nil, nil
}

func (m *mockReaperStore) ListExpiredRuns(ctx context.Context) ([]domain.JobRun, error) {
	if m.listExpiredRunsFn != nil {
		return m.listExpiredRunsFn(ctx)
	}
	return nil, nil
}

func (m *mockReaperStore) UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error {
	if m.updateRunStatusFn != nil {
		return m.updateRunStatusFn(ctx, id, from, to, fields)
	}
	return nil
}

// MoveRuns applies each move through UpdateRunStatus, under the fences it names.
func (m *mockReaperStore) MoveRuns(ctx context.Context, moves []store.RunMove) ([]error, error) {
	results := make([]error, len(moves))
	for i := range moves {
		move := moves[i]
		moveCtx := ctx
		if move.Claim != 0 {
			moveCtx = store.WithRunClaim(moveCtx, move.RunID, move.Claim)
		}
		if move.Silence != nil {
			moveCtx = store.WithRunSilentSince(moveCtx, move.RunID, move.Silence.LastBeat)
		}
		results[i] = m.UpdateRunStatus(moveCtx, move.RunID, move.From, move.To, move.Fields)
	}
	return results, nil
}

// GetJobsByIDs reads each job through GetJob.
func (m *mockReaperStore) GetJobsByIDs(ctx context.Context, _ store.SystemScope, ids []string) (map[string]*domain.Job, error) {
	jobs := make(map[string]*domain.Job, len(ids))
	for _, id := range ids {
		job, err := m.GetJob(ctx, id)
		if err != nil {
			return nil, err
		}
		if job != nil {
			jobs[id] = job
		}
	}
	return jobs, nil
}

func (m *mockReaperStore) ResumeFromReceivedWait(ctx context.Context, triggerID, runID string) (bool, error) {
	if m.resumeFromReceivedWaitFn != nil {
		return m.resumeFromReceivedWaitFn(ctx, triggerID, runID)
	}
	return false, nil
}

func (m *mockReaperStore) GetJob(ctx context.Context, id string) (*domain.Job, error) {
	if m.getJobFn != nil {
		return m.getJobFn(ctx, id)
	}
	return nil, nil
}

func (m *mockReaperStore) ListStalledWorkflowRuns(ctx context.Context, threshold time.Duration) ([]domain.WorkflowRun, error) {
	if m.listStalledWorkflowRunsFn != nil {
		return m.listStalledWorkflowRunsFn(ctx, threshold)
	}
	return nil, nil
}

func (m *mockReaperStore) ListStepRunsByWorkflowRun(ctx context.Context, workflowRunID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepRun, error) {
	if m.listStepRunsByWfRunFn != nil {
		return m.listStepRunsByWfRunFn(ctx, workflowRunID, limit, cursor)
	}
	return nil, nil
}

func (m *mockReaperStore) UpdateWorkflowRunStatusScoped(ctx context.Context, _ store.ProjectScope, id string, from, to domain.WorkflowRunStatus, fields map[string]any) error {
	if m.updateWorkflowRunStatusFn != nil {
		return m.updateWorkflowRunStatusFn(ctx, id, from, to, fields)
	}
	return nil
}

func (m *mockReaperStore) UpdateStepRunStatus(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any) error {
	if m.updateStepRunStatusFn != nil {
		return m.updateStepRunStatusFn(ctx, id, status, fields)
	}
	return nil
}

func (m *mockReaperStore) GetRun(ctx context.Context, id string) (*domain.JobRun, error) {
	if m.getRunFn != nil {
		return m.getRunFn(ctx, id)
	}
	return nil, nil
}

func (m *mockReaperStore) GetStepRunByWorkflowRunAndRef(ctx context.Context, workflowRunID, stepRef string) (*domain.WorkflowStepRun, error) {
	if m.getStepRunByRunAndRefFn != nil {
		return m.getStepRunByRunAndRefFn(ctx, workflowRunID, stepRef)
	}
	return nil, nil
}

func (m *mockReaperStore) UpdateWorkflowStepApproval(ctx context.Context, id, status, approvedBy string, approvedAt *time.Time, errMsg string) error {
	if m.updateWorkflowApprovalFn != nil {
		return m.updateWorkflowApprovalFn(ctx, id, status, approvedBy, approvedAt, errMsg)
	}
	return nil
}

func (m *mockReaperStore) DeleteWorkflowRunsFinishedBefore(ctx context.Context, before time.Time, limit int) (int64, error) {
	if m.deleteOldWorkflowRunsFn != nil {
		return m.deleteOldWorkflowRunsFn(ctx, before, limit)
	}
	return 0, nil
}

func (m *mockReaperStore) UpdateEventTriggerStatus(ctx context.Context, id, status string, responsePayload json.RawMessage, receivedAt *time.Time, errMsg string) error {
	if m.updateEventTriggerStatusFn != nil {
		return m.updateEventTriggerStatusFn(ctx, id, status, responsePayload, receivedAt, errMsg)
	}
	return nil
}

func (m *mockReaperStore) UpdateEventTriggerStatusFrom(ctx context.Context, id, _, status string, responsePayload json.RawMessage, receivedAt *time.Time, errMsg string) error {
	return m.UpdateEventTriggerStatus(ctx, id, status, responsePayload, receivedAt, errMsg)
}

func (m *mockReaperStore) ListReceivedEventTriggersWithStaleSteps(ctx context.Context) ([]domain.EventTrigger, error) {
	if m.listReceivedEventTriggersWithStaleStepsFn != nil {
		return m.listReceivedEventTriggersWithStaleStepsFn(ctx)
	}
	return nil, nil
}

func (m *mockReaperStore) DeleteEventTriggersFinishedBefore(ctx context.Context, before time.Time, limit int) (int64, error) {
	if m.deleteEventTriggersFinishedBeforeFn != nil {
		return m.deleteEventTriggersFinishedBeforeFn(ctx, before, limit)
	}
	return 0, nil
}

func (m *mockReaperStore) CancelNonTerminalStepRuns(ctx context.Context, workflowRunID string, finishedAt time.Time, reason string) (int64, error) {
	if m.cancelNonTerminalStepRunsFn != nil {
		return m.cancelNonTerminalStepRunsFn(ctx, workflowRunID, finishedAt, reason)
	}
	return 0, nil
}

func (m *mockReaperStore) CancelJobRunsByWorkflowRun(ctx context.Context, workflowRunID string, finishedAt time.Time, reason string) (int64, error) {
	if m.cancelJobRunsByWorkflowRunFn != nil {
		return m.cancelJobRunsByWorkflowRunFn(ctx, workflowRunID, finishedAt, reason)
	}
	return 0, nil
}

// Audit reaper interface stubs for mockReaperStore.
func (m *mockReaperStore) DeleteAuditEventsBefore(_ context.Context, _ string, _ time.Time) (int64, error) {
	return 0, nil
}

func (m *mockReaperStore) DeleteAuditEventsBeforeExcluding(_ context.Context, _ time.Time, _ []string) (int64, error) {
	return 0, nil
}

func (m *mockReaperStore) ListAuditEventsDeadletter(_ context.Context, _ int) ([]domain.AuditEvent, []string, error) {
	return nil, nil, nil
}

func (m *mockReaperStore) AppendAuditEvents(context.Context, ...*domain.AuditEvent) error {
	return nil
}

func (m *mockReaperStore) DeleteAuditEventDeadletter(_ context.Context, _, _ string) error {
	return nil
}

func (m *mockReaperStore) ListAuditEventsDeadletterWithAttempts(_ context.Context, _ int) ([]domain.AuditEvent, []string, []store.AuditDeadletterAttemptInfo, error) {
	return nil, nil, nil, nil
}

func (m *mockReaperStore) IncrementAuditDeadletterAttempt(_ context.Context, _ string) error {
	return nil
}

func (m *mockReaperStore) MarkAuditDeadletterReclaimed(_ context.Context, _, _ string) error {
	return nil
}

func (m *mockReaperStore) ReplayAuditEventDeadletter(_ context.Context, _, _, _ string) (*domain.AuditEvent, bool, error) {
	return nil, false, nil
}

func (m *mockReaperStore) DeleteAuditDeadletterOlderThan(_ context.Context, _ time.Time) (map[string]int64, error) {
	return nil, nil
}

func (m *mockReaperStore) ArchiveConsumedOutboxBatch(_ context.Context, _ time.Duration, _ int) (int64, error) {
	return 0, nil
}

func (m *mockReaperStore) DeleteOutboxHistoryPastRetention(ctx context.Context, before time.Time, limit int) (int64, error) {
	if m.deleteOutboxHistoryFn != nil {
		return m.deleteOutboxHistoryFn(ctx, before, limit)
	}
	return 0, nil
}

func (m *mockReaperStore) PurgeQuarantinedOutboxOlderThan(ctx context.Context, before time.Time, limit int) (int64, error) {
	if m.purgeQuarantinedOutboxFn != nil {
		return m.purgeQuarantinedOutboxFn(ctx, before, limit)
	}
	return 0, nil
}

// mockWorkflowCallback implements WorkflowCallback for testing.
type mockWorkflowCallback struct {
	onJobRunTerminalFn func(ctx context.Context, run *domain.JobRun) error
	onEventReceivedFn  func(ctx context.Context, trigger *domain.EventTrigger) error
	onStepCompletedFn  func(ctx context.Context, workflowRunID string, stepRunID string)
	onStepFailedFn     func(ctx context.Context, workflowRunID string, stepRunID string)
	resumeWorkflowFn   func(ctx context.Context, workflowRunID string) error
	approveStepFn      func(ctx context.Context, workflowRunID, stepRef, approver string) error
	endRunsFn          func(ctx context.Context, scope store.ProjectScope, ids []string, end domain.WorkflowRunEnd) ([]string, error)
	reconcileFn        func(ctx context.Context, workflowRunID string) error
}

func (m *mockWorkflowCallback) EndRuns(ctx context.Context, scope store.ProjectScope, ids []string, end domain.WorkflowRunEnd) ([]string, error) {
	if m.endRunsFn != nil {
		return m.endRunsFn(ctx, scope, ids, end)
	}
	return ids, nil
}

// OnJobRunsTerminal hands each run to OnJobRunTerminal, as the engine does.
func (m *mockWorkflowCallback) OnJobRunsTerminal(ctx context.Context, runs []*domain.JobRun) error {
	errs := make([]error, 0, len(runs))
	for _, run := range runs {
		errs = append(errs, m.OnJobRunTerminal(ctx, run))
	}
	return errors.Join(errs...)
}

func (m *mockWorkflowCallback) ReconcileWorkflowRun(ctx context.Context, workflowRunID string) error {
	if m.reconcileFn != nil {
		return m.reconcileFn(ctx, workflowRunID)
	}
	return nil
}

func (m *mockWorkflowCallback) OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error {
	if m.onJobRunTerminalFn != nil {
		return m.onJobRunTerminalFn(ctx, run)
	}
	return nil
}

func (m *mockWorkflowCallback) OnEventReceived(ctx context.Context, trigger *domain.EventTrigger) error {
	if m.onEventReceivedFn != nil {
		return m.onEventReceivedFn(ctx, trigger)
	}
	return nil
}

func (m *mockWorkflowCallback) OnStepCompleted(ctx context.Context, workflowRunID, stepRunID string) {
	if m.onStepCompletedFn != nil {
		m.onStepCompletedFn(ctx, workflowRunID, stepRunID)
	}
}

func (m *mockWorkflowCallback) OnStepFailed(ctx context.Context, workflowRunID, stepRunID string) {
	if m.onStepFailedFn != nil {
		m.onStepFailedFn(ctx, workflowRunID, stepRunID)
	}
}

func (m *mockWorkflowCallback) ResumeWorkflowRun(ctx context.Context, workflowRunID string) error {
	if m.resumeWorkflowFn != nil {
		return m.resumeWorkflowFn(ctx, workflowRunID)
	}
	return nil
}

func (m *mockWorkflowCallback) ApproveStep(ctx context.Context, workflowRunID, stepRef, approver string) error {
	if m.approveStepFn != nil {
		return m.approveStepFn(ctx, workflowRunID, stepRef, approver)
	}
	return nil
}

// DatabaseTime answers with dbNow, or with the test process's clock.
func (m *mockReaperStore) DatabaseTime(context.Context) (time.Time, error) {
	if m.dbErr != nil {
		return time.Time{}, m.dbErr
	}
	return cmp.Or(m.dbNow, time.Now()), nil
}

func (m *mockReaperStore) ListDLQDepthByJob(context.Context) ([]store.DLQJobDepth, error) {
	return nil, nil
}

func (*mockReaperStore) PurgeDeadAPIKeys(context.Context, time.Time, int) (int64, error) {
	return 0, nil
}

func (*mockReaperStore) DeleteAuditDeadletterOlderThanWithAudit(context.Context, time.Time, int) (map[string]int64, error) {
	return nil, nil
}

func (*mockReaperStore) ListOrphanedStepRuns(context.Context) ([]store.OrphanedStepRun, error) {
	return nil, nil
}

func (*mockReaperStore) ResetStuckWebhookDeliveries(context.Context) (int64, error) {
	return 0, nil
}

func (*mockReaperStore) ScheduleStepRepairs(context.Context, time.Duration, int) (int64, error) {
	return 0, nil
}

func (*mockReaperStore) ListWaitingStepRunsWithoutWait(
	context.Context, time.Duration, int,
) ([]store.ApprovalStepMissingApproval, error) {
	return nil, nil
}

func (*mockReaperStore) ReopenWaitingStepRun(context.Context, string) (bool, error) {
	return false, nil
}

func (*mockReaperStore) ListQueueDepthByJob(context.Context) ([]store.QueueJobDepth, error) {
	return nil, nil
}

func (*mockReaperStore) ListAPIKeysDueRotation(context.Context) ([]domain.APIKey, error) {
	return nil, nil
}

func (*mockReaperStore) GetProjectQuota(context.Context, store.ProjectScope) (*store.ProjectQuota, error) {
	return nil, nil
}

func (*mockReaperStore) StartAPIKeyRotation(context.Context, store.ProjectScope, string, *domain.APIKey) error {
	return nil
}

func (*mockReaperStore) FinishAPIKeyRotation(context.Context, store.ProjectScope, string, string, time.Time, domain.AuditEvent) error {
	return nil
}

func (*mockReaperStore) AbandonAPIKeyRotation(context.Context, store.ProjectScope, string, string) error {
	return nil
}

func (*mockReaperStore) DisableAPIKeyAutoRotation(context.Context, string) error {
	return nil
}

func (*mockReaperStore) ListApprovalsPastReminderPoint(context.Context) ([]domain.WorkflowStepApproval, error) {
	return nil, nil
}

func (*mockReaperStore) ListEnabledNotificationChannels(context.Context, string) ([]domain.NotificationChannel, error) {
	return nil, nil
}

func (*mockReaperStore) ListEnabledNotificationChannelsByProjectIDs(
	context.Context, []string,
) (map[string][]domain.NotificationChannel, error) {
	return nil, nil
}

func (*mockReaperStore) CreateNotificationDelivery(context.Context, *domain.NotificationDelivery) error {
	return nil
}

func (*mockReaperStore) GetWorkflowRun(context.Context, string) (*domain.WorkflowRun, error) {
	return nil, nil
}

func (*mockReaperStore) GetWorkflowRunsByIDs(context.Context, []string) (map[string]*domain.WorkflowRun, error) {
	return map[string]*domain.WorkflowRun{}, nil
}

func (m *mockReaperStore) GetRunsByIDs(ctx context.Context, ids []string) (map[string]*domain.JobRun, error) {
	runs := make(map[string]*domain.JobRun, len(ids))
	for _, id := range ids {
		if m.getRunFn == nil {
			continue
		}
		run, err := m.GetRun(ctx, id)
		if err != nil {
			return nil, err
		}
		if run != nil {
			runs[id] = run
		}
	}
	return runs, nil
}
