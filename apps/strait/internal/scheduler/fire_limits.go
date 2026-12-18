package scheduler

import (
	"context"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

// The run of a buffered trigger, debounced or batched, is admitted when it is
// created: its limits were not counted while it waited.

// errJobRateLimited is a throttle that holds back one job, not its project.
var errJobRateLimited = fmt.Errorf("job rate limit: %w", queue.ErrEnqueueThrottled)

// fireTxStore opens the transaction a buffered trigger fires in.
type fireTxStore interface {
	WithTx(ctx context.Context, fn func(context.Context, store.DBTX) error) error
}

// inFireTx runs fn in a transaction that holds the project's admission lock, so
// the limit checks and the run insert cannot interleave with another admission.
// The lock comes before the rows of the buffered triggers, as it does when the
// API buffers one.
func inFireTx(ctx context.Context, txs fireTxStore, projectID string, fn func(context.Context, store.DBTX) error) error {
	return txs.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		if err := store.LockProjectAdmission(txCtx, tx, projectID); err != nil {
			return fmt.Errorf("acquire admission lock for a buffered trigger: %w", err)
		}
		return fn(txCtx, tx)
	})
}

// checkFireLimits holds one more run of the job to the limits of its project and
// to its own. A refusal is queue.ErrEnqueueThrottled, and errJobRateLimited when
// it holds back only this job.
func checkFireLimits(ctx context.Context, limits CronAdmissionStore, job *domain.Job) error {
	scope, err := store.NewProjectScope(job.ProjectID)
	if err != nil {
		return err
	}
	quota, err := limits.GetProjectQuota(ctx, scope)
	if err != nil {
		return err
	}
	if err := checkProjectFireQuota(ctx, limits, job, quota); err != nil {
		return err
	}
	return checkJobFireRateLimit(ctx, limits, job)
}

func checkProjectFireQuota(ctx context.Context, limits CronAdmissionStore, job *domain.Job, quota *store.ProjectQuota) error {
	if quota == nil {
		return nil
	}
	if err := checkProjectQueuedQuota(ctx, limits, job.ProjectID, quota.MaxQueuedRuns); err != nil {
		return err
	}
	if err := checkProjectExecutingQuota(ctx, limits, job.ProjectID, quota.MaxExecutingRuns); err != nil {
		return err
	}
	return checkProjectDailyCostQuota(ctx, limits, job.ProjectID, quota)
}

func checkProjectQueuedQuota(ctx context.Context, limits CronAdmissionStore, projectID string, limit int) error {
	if limit <= 0 {
		return nil
	}
	queued, err := limits.CountProjectQueuedRuns(ctx, projectID)
	if err != nil {
		return err
	}
	if queued >= limit {
		return queue.ErrEnqueueThrottled
	}
	return nil
}

func checkProjectExecutingQuota(ctx context.Context, limits CronAdmissionStore, projectID string, limit int) error {
	if limit <= 0 {
		return nil
	}
	active, err := limits.CountProjectActiveRuns(ctx, projectID)
	if err != nil {
		return err
	}
	if active >= limit {
		return queue.ErrEnqueueThrottled
	}
	return nil
}

func checkProjectDailyCostQuota(ctx context.Context, limits CronAdmissionStore, projectID string, quota *store.ProjectQuota) error {
	if quota.MaxDailyCostMicrousd <= 0 {
		return nil
	}
	tz := quota.Timezone
	if tz == "" {
		tz = "UTC"
	}
	cost, err := limits.SumProjectDailyCostMicrousd(ctx, projectID, tz)
	if err != nil {
		return err
	}
	if cost >= quota.MaxDailyCostMicrousd {
		return queue.ErrEnqueueThrottled
	}
	return nil
}

func checkJobFireRateLimit(ctx context.Context, limits CronAdmissionStore, job *domain.Job) error {
	if job.RateLimitMax > 0 && job.RateLimitWindowSecs > 0 {
		since := time.Now().Add(-time.Duration(job.RateLimitWindowSecs) * time.Second)
		count, countErr := limits.CountRunsForJobSince(ctx, job.ID, since)
		if countErr != nil {
			return countErr
		}
		if count >= job.RateLimitMax {
			return errJobRateLimited
		}
	}
	return nil
}
