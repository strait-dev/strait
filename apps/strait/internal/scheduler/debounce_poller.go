package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/usage"
)

const (
	debounceAdmissionRetryBackoff = 5 * time.Minute
	// debounceMaxPages bounds one pass, so that a backlog does not hold the
	// advisory lock for ever. The next pass goes on from the oldest trigger left.
	debounceMaxPages = 16
	// debounceParallelProjects is how many projects fire at once. Each takes one
	// pool connection for its transaction, beside the one of the advisory lock,
	// so a pass holds at most three of the background pool's connections.
	debounceParallelProjects = 2
)

// errJobRateLimited is a throttle that holds back one job, not its project.
var errJobRateLimited = fmt.Errorf("job rate limit: %w", queue.ErrEnqueueThrottled)

// DebouncePoller polls for due debounce_pending entries and creates runs.
type DebouncePoller struct {
	store    store.DebounceStore
	queue    queue.Queue
	interval time.Duration
}

func NewDebouncePoller(s store.DebounceStore, q queue.Queue, interval time.Duration) *DebouncePoller {
	if interval <= 0 {
		interval = time.Second
	}
	return &DebouncePoller{store: s, queue: q, interval: interval}
}

// Job fires the debounced triggers that came due.
func (p *DebouncePoller) Job() Job {
	return Job{
		Name: "debounce_poller", Interval: p.interval,
		LockID: debounceAdvisoryLockID, Locker: p.store, Pass: p.pollLocked,
	}
}

func (p *DebouncePoller) poll(ctx context.Context) {
	if err := p.Job().RunOnce(ctx); err != nil {
		slog.Warn("debounce poller: advisory lock cycle failed", "error", err)
	}
}

// pollLocked fires due triggers page by page until a page is not full, or the
// pass has read its most pages. A trigger that did not fire and is still due is
// put off until the next pass, so it cannot fill the next page.
func (p *DebouncePoller) pollLocked(ctx context.Context) error {
	var held store.HeldDebounces
	for page := 0; page < debounceMaxPages && ctx.Err() == nil; page++ {
		due, err := p.store.ListDueDebouncePending(ctx, held)
		if err != nil {
			slog.Error("debounce poller: list due", "error", err)
			return nil
		}
		projects := lo.PartitionBy(due, func(d domain.DebouncePending) string { return d.ProjectID })
		putOff := make([]store.HeldDebounces, len(projects))
		fanOut(ctx, debounceParallelProjects, "fire debounced project", len(projects), func(ctx context.Context, i int) {
			putOff[i] = p.fireProject(ctx, projects[i])
		})
		for _, h := range putOff {
			held.Merge(h)
		}
		if len(due) < store.DueDebouncePage {
			return nil
		}
	}
	return nil
}

// fireProject fires due triggers of one project in turn, as its admission lock
// would have them do anyway. A limit that refuses one puts off the triggers
// behind it: the project's, or only the job's when the limit is the job's.
func (p *DebouncePoller) fireProject(ctx context.Context, items []domain.DebouncePending) store.HeldDebounces {
	var held store.HeldDebounces
	for i := range items {
		item := items[i]
		if slices.Contains(held.JobIDs, item.JobID) {
			continue
		}
		err := p.fireDue(ctx, item)
		switch {
		case err == nil:
		case errors.Is(err, errJobRateLimited):
			held.JobIDs = append(held.JobIDs, item.JobID)
		case errors.Is(err, queue.ErrEnqueueThrottled), errors.Is(err, usage.ErrServiceDegraded):
			held.ProjectIDs = append(held.ProjectIDs, item.ProjectID)
			return held
		default:
			held.IDs = append(held.IDs, item.ID)
		}
	}
	return held
}

// fireDue turns one due pending trigger into a run. The claim locks the row until
// the run is committed and the row deleted, so a trigger that arrives meanwhile
// waits and then starts a new pending row. An error means the trigger neither
// fired nor was dropped.
func (p *DebouncePoller) fireDue(ctx context.Context, item domain.DebouncePending) error {
	var claimed *domain.DebouncePending
	err := p.inFireTx(ctx, item.ProjectID, func(txCtx context.Context, tx store.DBTX) error {
		pending, ok, err := p.store.ClaimDueDebouncePendingInTx(txCtx, tx, item.ID)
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
		return nil
	case claimed == nil:
		slog.Error("debounce poller: claim", "id", item.ID, "job_id", item.JobID, "error", err)
		return err
	default:
		return p.settleFailedFire(ctx, *claimed, err)
	}
}

// settleFailedFire decides what happens to a pending trigger whose transaction
// rolled back. It runs outside that transaction, and returns the error of a
// trigger it did not settle.
//
//nolint:nestif // usage admission and the durability of a rolled back fire stay in one place
func (p *DebouncePoller) settleFailedFire(ctx context.Context, d domain.DebouncePending, fireErr error) error {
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
			return fireErr
		}
	}
	if err := p.completeApart(ctx, d, rejected); err != nil {
		slog.Error("debounce poller: complete claimed pending", "id", d.ID, "job_id", d.JobID, "error", err)
		return err
	}
	return nil
}

// completeApart completes a pending trigger whose fire transaction rolled back.
func (p *DebouncePoller) completeApart(ctx context.Context, d domain.DebouncePending, rejected string) error {
	return p.store.WithTx(ctx, func(ctx context.Context, tx store.DBTX) error {
		return p.completePending(ctx, tx, d, rejected)
	})
}

// completePending deletes the pending trigger unless a newer one replaced it.
// rejected is set when the trigger is dropped without a run, and is recorded
// with the delete.
func (p *DebouncePoller) completePending(ctx context.Context, tx store.DBTX, d domain.DebouncePending, rejected string) error {
	completed, err := p.store.CompleteDebouncePendingInTx(ctx, tx, d.ID, d.FireAt)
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
		ProjectID:  d.ProjectID,
		TargetType: domain.RejectedTargetJob, TargetID: d.JobID, Reason: rejected, PendingID: d.ID,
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
	run := newDebounceRun(d, job, time.Now())
	run.Metadata = withTriggerTrace(ctx, "debounce.FireRun", d.Traceparent, nil, run.Metadata)
	return "", triggerAcceptedRun(ctx, p.queue, tx, run)
}

// inFireTx runs fn in a transaction that holds the project's admission lock, so
// the limit checks and the run insert cannot interleave with another admission.
func (p *DebouncePoller) inFireTx(ctx context.Context, projectID string, fn func(context.Context, store.DBTX) error) error {
	return p.store.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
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
			return errJobRateLimited
		}
	}
	return nil
}
