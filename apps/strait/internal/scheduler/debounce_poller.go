package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/usage"
)

const (
	debounceAdvisoryLockID        int64 = 900001
	debounceAdmissionRetryBackoff       = 5 * time.Minute
)

// DebouncePoller polls for due debounce_pending entries and creates runs.
type DebouncePoller struct {
	store    store.DebounceStore
	queue    queue.Queue
	interval time.Duration
}

// debounceTxStore lets the poller claim a pending trigger, create its run and
// delete it in one transaction.
type debounceTxStore interface {
	WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error
	ClaimDueDebouncePendingInTx(ctx context.Context, tx store.DBTX, id string) (*domain.DebouncePending, bool, error)
	CompleteDebouncePendingInTx(ctx context.Context, tx store.DBTX, id string, fireAt time.Time) (bool, error)
}

var _ debounceTxStore = (*store.Queries)(nil)

func NewDebouncePoller(s store.DebounceStore, q queue.Queue, interval time.Duration) *DebouncePoller {
	if interval <= 0 {
		interval = time.Second
	}
	return &DebouncePoller{store: s, queue: q, interval: interval}
}

func (p *DebouncePoller) Run(ctx context.Context) {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runSchedulerCycleCheckIn(ctx, p.interval, func() {
				p.poll(ctx)
			})
		}
	}
}

func (p *DebouncePoller) poll(ctx context.Context) {
	_, err := runWithOptionalAdvisoryLock(ctx, p.store, debounceAdvisoryLockID, p.pollLocked)
	if err != nil {
		slog.Warn("debounce poller: advisory lock cycle failed", "error", err)
		return
	}
}

func (p *DebouncePoller) pollLocked(ctx context.Context) error {
	items, err := p.store.ListDueDebouncePending(ctx)
	if err != nil {
		slog.Error("debounce poller: list due", "error", err)
		return nil
	}

	for _, item := range items {
		p.fireDue(ctx, item)
	}
	return nil
}

// fireDue turns one due pending trigger into a run. The claim locks the row until
// the run is committed and the row deleted, so a trigger that arrives meanwhile
// waits and then starts a new pending row.
func (p *DebouncePoller) fireDue(ctx context.Context, item domain.DebouncePending) {
	var claimed *domain.DebouncePending
	err := p.inFireTx(ctx, item.ProjectID, func(txCtx context.Context, tx store.DBTX) error {
		pending, ok, err := p.claimPending(txCtx, tx, item.ID)
		if err != nil || !ok {
			return err
		}
		claimed = pending
		rejected, err := p.fireDebounce(txCtx, tx, *pending)
		if err != nil {
			return err
		}
		return p.completePending(txCtx, tx, *pending, rejected)
	})
	switch {
	case err == nil:
	case claimed == nil:
		slog.Error("debounce poller: claim", "id", item.ID, "job_id", item.JobID, "error", err)
	default:
		p.settleFailedFire(ctx, *claimed, err)
	}
}

// settleFailedFire decides what happens to a pending trigger whose transaction
// rolled back. It runs outside that transaction.
func (p *DebouncePoller) settleFailedFire(ctx context.Context, d domain.DebouncePending, fireErr error) {
	var rejected string
	if errors.Is(fireErr, usage.ErrOverLimit) {
		// A project limit refused the run, exactly as it would refuse a direct trigger.
		// The pending fire is dropped so it does not retry into the next period.
		slog.Warn("debounce poller: dropping fire, project limit reached", "id", d.ID, "job_id", d.JobID, "error", fireErr)
		rejected, _ = runs.RejectionReason(fireErr)
	} else {
		existing, getErr := p.getPendingRun(ctx, d)
		if getErr != nil && !errors.Is(getErr, store.ErrRunNotFound) {
			slog.Warn("debounce poller: failed to verify existing debounce run", "id", d.ID, "job_id", d.JobID, "error", getErr)
		}
		if getErr != nil || existing == nil {
			slog.Error("debounce poller: fire", "id", d.ID, "job_id", d.JobID, "error", fireErr)
			if errors.Is(fireErr, queue.ErrEnqueueThrottled) || errors.Is(fireErr, usage.ErrServiceDegraded) {
				p.rescheduleThrottledPending(ctx, d)
			}
			return
		}
	}
	if err := p.completeApart(ctx, d, rejected); err != nil {
		slog.Error("debounce poller: complete claimed pending", "id", d.ID, "job_id", d.JobID, "error", err)
	}
}

func (p *DebouncePoller) claimPending(ctx context.Context, tx store.DBTX, id string) (*domain.DebouncePending, bool, error) {
	if txStore, ok := p.store.(debounceTxStore); ok && tx != nil {
		return txStore.ClaimDueDebouncePendingInTx(ctx, tx, id)
	}
	return p.store.ClaimDueDebouncePending(ctx, id)
}

// completeApart completes a pending trigger whose fire transaction rolled back.
func (p *DebouncePoller) completeApart(ctx context.Context, d domain.DebouncePending, rejected string) error {
	txStore, ok := p.store.(debounceTxStore)
	if !ok {
		return p.completePending(ctx, nil, d, rejected)
	}
	return txStore.WithTx(ctx, func(ctx context.Context, tx store.DBTX) error {
		return p.completePending(ctx, tx, d, rejected)
	})
}

// completePending deletes the pending trigger unless a newer one replaced it.
// rejected is set when the trigger is dropped without a run, and is recorded
// with the delete.
func (p *DebouncePoller) completePending(ctx context.Context, tx store.DBTX, d domain.DebouncePending, rejected string) error {
	var (
		completed bool
		err       error
	)
	if txStore, ok := p.store.(debounceTxStore); ok && tx != nil {
		completed, err = txStore.CompleteDebouncePendingInTx(ctx, tx, d.ID, d.FireAt)
	} else {
		completed, err = p.store.CompleteDebouncePending(ctx, d.ID, d.FireAt)
	}
	if err != nil {
		return fmt.Errorf("complete debounce pending: %w", err)
	}
	if !completed {
		slog.Info("debounce poller: claimed pending superseded before completion", "id", d.ID, "job_id", d.JobID)
		return nil
	}
	if rejected == "" {
		return nil
	}
	slog.Info("debounce poller: trigger dropped", "id", d.ID, "job_id", d.JobID, "reason", rejected)
	return runs.PublishRejections(ctx, tx, runs.Rejection{
		ProjectID: d.ProjectID,
		TriggerRejection: domain.TriggerRejection{
			TargetType: domain.RejectedTargetJob, TargetID: d.JobID, Reason: rejected, PendingID: d.ID,
		},
	})
}

func (p *DebouncePoller) rescheduleThrottledPending(ctx context.Context, d domain.DebouncePending) {
	nextFireAt := time.Now().UTC().Add(debounceAdmissionRetryBackoff)
	rescheduled, err := p.store.RescheduleDebouncePending(ctx, d.ID, d.FireAt, nextFireAt)
	if err != nil {
		slog.Error("debounce poller: reschedule throttled pending", "id", d.ID, "job_id", d.JobID, "error", err)
		return
	}
	if !rescheduled {
		slog.Info("debounce poller: throttled pending superseded before reschedule", "id", d.ID, "job_id", d.JobID)
	}
}

// getPendingRun reads the run a pending trigger would have created, through the
// project the trigger belongs to.
func (p *DebouncePoller) getPendingRun(ctx context.Context, d domain.DebouncePending) (*domain.JobRun, error) {
	scope, err := store.NewProjectScope(d.ProjectID)
	if err != nil {
		return nil, fmt.Errorf("debounce poller: read run %s: %w", d.ID, err)
	}
	return p.store.GetRunScoped(ctx, scope, d.ID)
}

// fireDebounce starts the run of a pending trigger. A job that takes no runs
// drops the trigger instead, and rejected says why.
func (p *DebouncePoller) fireDebounce(ctx context.Context, tx store.DBTX, d domain.DebouncePending) (rejected string, err error) {
	scope, err := store.NewProjectScope(d.ProjectID)
	if err != nil {
		return "", fmt.Errorf("debounce poller: read job %s: %w", d.JobID, err)
	}
	job, err := p.store.GetJobScoped(ctx, scope, d.JobID)
	if err != nil {
		return "", err
	}
	if err := runs.CheckJob(job); err != nil {
		if reason, ok := runs.RejectionReason(err); ok {
			return reason, nil
		}
		return "", err
	}
	if err := p.checkFireLimits(ctx, job); err != nil {
		return "", err
	}
	return "", triggerAcceptedRun(ctx, p.queue, tx, newDebounceRun(d, job, time.Now()))
}

// inFireTx runs fn in a transaction that holds the project's admission lock, so
// the limit checks and the run insert cannot interleave with another admission.
// A store without transactions runs fn directly.
func (p *DebouncePoller) inFireTx(ctx context.Context, projectID string, fn func(context.Context, store.DBTX) error) error {
	txStore, ok := p.store.(debounceTxStore)
	if !ok {
		return fn(ctx, nil)
	}
	return txStore.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		if err := store.LockProjectAdmission(txCtx, tx, projectID); err != nil {
			return fmt.Errorf("acquire debounce admission lock: %w", err)
		}
		return fn(txCtx, tx)
	})
}

func (p *DebouncePoller) checkFireLimits(ctx context.Context, job *domain.Job) error {
	scope, err := store.NewProjectScope(job.ProjectID)
	if err != nil {
		return err
	}
	quota, err := p.store.GetProjectQuota(ctx, scope)
	if err != nil {
		return err
	}
	if err := p.checkProjectFireQuota(ctx, job, quota); err != nil {
		return err
	}
	return p.checkJobFireRateLimit(ctx, job)
}

func (p *DebouncePoller) checkProjectFireQuota(ctx context.Context, job *domain.Job, quota *store.ProjectQuota) error {
	if quota == nil {
		return nil
	}
	if err := p.checkProjectQueuedQuota(ctx, job.ProjectID, quota.MaxQueuedRuns); err != nil {
		return err
	}
	if err := p.checkProjectExecutingQuota(ctx, job.ProjectID, quota.MaxExecutingRuns); err != nil {
		return err
	}
	return p.checkProjectDailyCostQuota(ctx, job.ProjectID, quota)
}

func (p *DebouncePoller) checkProjectQueuedQuota(ctx context.Context, projectID string, limit int) error {
	if limit <= 0 {
		return nil
	}
	queued, err := p.store.CountProjectQueuedRuns(ctx, projectID)
	if err != nil {
		return err
	}
	if queued >= limit {
		return queue.ErrEnqueueThrottled
	}
	return nil
}

func (p *DebouncePoller) checkProjectExecutingQuota(ctx context.Context, projectID string, limit int) error {
	if limit <= 0 {
		return nil
	}
	active, err := p.store.CountProjectActiveRuns(ctx, projectID)
	if err != nil {
		return err
	}
	if active >= limit {
		return queue.ErrEnqueueThrottled
	}
	return nil
}

func (p *DebouncePoller) checkProjectDailyCostQuota(ctx context.Context, projectID string, quota *store.ProjectQuota) error {
	if quota.MaxDailyCostMicrousd <= 0 {
		return nil
	}
	tz := quota.Timezone
	if tz == "" {
		tz = "UTC"
	}
	cost, err := p.store.SumProjectDailyCostMicrousd(ctx, projectID, tz)
	if err != nil {
		return err
	}
	if cost >= quota.MaxDailyCostMicrousd {
		return queue.ErrEnqueueThrottled
	}
	return nil
}

func (p *DebouncePoller) checkJobFireRateLimit(ctx context.Context, job *domain.Job) error {
	if job.RateLimitMax > 0 && job.RateLimitWindowSecs > 0 {
		since := time.Now().Add(-time.Duration(job.RateLimitWindowSecs) * time.Second)
		count, countErr := p.store.CountRunsForJobSince(ctx, job.ID, since)
		if countErr != nil {
			return countErr
		}
		if count >= job.RateLimitMax {
			return queue.ErrEnqueueThrottled
		}
	}
	return nil
}
