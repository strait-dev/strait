package runs

import (
	"context"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

var (
	// ErrQueuedQuota means the project holds as many queued runs as it may.
	ErrQueuedQuota = fmt.Errorf("%w: project queued quota exceeded", ErrLimitReached)
	// ErrExecutingQuota means the project runs as many runs as it may.
	ErrExecutingQuota = fmt.Errorf("%w: project executing quota exceeded", ErrLimitReached)
	// ErrJobRateLimit means the job's rate limit is used up.
	ErrJobRateLimit = fmt.Errorf("%w: job rate limit exceeded", ErrLimitReached)
	// ErrCostBudget means the project spent its daily cost budget.
	ErrCostBudget = fmt.Errorf("%w: project daily cost budget exceeded", ErrLimitReached)
	// ErrAdmissionBusy means other triggers held the locks of this one for too
	// long. The same trigger may be sent again.
	ErrAdmissionBusy = store.ErrAdmissionLockBusy
)

// AdmissionStore reads what the limits are checked against.
type AdmissionStore interface {
	CountProjectQueuedRuns(ctx context.Context, projectID string) (int, error)
	CountProjectActiveRuns(ctx context.Context, projectID string) (int, error)
	CountRunsForJobSince(ctx context.Context, jobID string, window time.Duration) (int, error)
	SumProjectDailyCostMicrousd(ctx context.Context, projectID, timezone string) (int64, error)
}

// routePreparer is a queue that has to set up a job's route before its first run.
type routePreparer interface {
	PrepareRouteForJob(ctx context.Context, job *domain.Job) error
}

// Admission checks the limits a new run must pass: the project's queued and
// executing quotas, the job's rate limit and the project's daily cost budget.
// Every source that creates a run when asked uses it, so a limit means the same
// whichever way the run was asked for.
type Admission struct {
	Store AdmissionStore
	Queue Queue
	// Observe, when set, is told how Guard held the limits: direct, transaction
	// or fallback.
	Observe func(ctx context.Context, path string)
}

// CheckCostBudget returns ErrCostBudget once the project spent its daily budget.
func (a Admission) CheckCostBudget(ctx context.Context, projectID string, quota *store.ProjectQuota) error {
	if quota == nil || quota.MaxDailyCostMicrousd <= 0 {
		return nil
	}
	timezone := quota.Timezone
	if timezone == "" {
		timezone = "UTC"
	}
	spent, err := a.Store.SumProjectDailyCostMicrousd(ctx, projectID, timezone)
	if err != nil {
		return fmt.Errorf("evaluate daily cost budget (timezone: %s): %w", timezone, err)
	}
	if spent >= quota.MaxDailyCostMicrousd {
		return ErrCostBudget
	}
	return nil
}

// Guard checks the count limits of a job and its project and calls fn. When a
// limit applies and the store has transactions, fn runs in the transaction that
// holds the counted rows, which it gets as tx, so the run it creates there is
// counted by the next check. Otherwise tx is nil.
func (a Admission) Guard(ctx context.Context, job *domain.Job, quota *store.ProjectQuota, fn func(ctx context.Context, tx store.DBTX) error) error {
	if preparer, ok := a.Queue.(routePreparer); ok {
		if err := preparer.PrepareRouteForJob(ctx, job); err != nil {
			return fmt.Errorf("prepare trigger queue route: %w", err)
		}
	}
	if !NeedsTransaction(job, quota) {
		a.observe(ctx, "direct")
		return fn(ctx, nil)
	}
	if txStore, ok := a.Store.(triggerTxStore); ok {
		a.observe(ctx, "transaction")
		_, nested := store.TxFromContext(ctx)
		return txStore.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
			return a.guardInTx(txCtx, tx, nested, job, quota, fn)
		})
	}
	a.observe(ctx, "fallback")
	if err := a.checkCounts(ctx, nil, job, quota); err != nil {
		return err
	}
	return fn(ctx, nil)
}

// GuardProject holds the project's run quotas for a run that has no job, such as a workflow run, inside tx, the
// transaction that inserts the run: it takes the project's admission lock that job triggers and schedule fires take,
// then counts, so the run counts once against the quotas as a job run does (specs/admission, WorkflowAdmits). A
// project without run quotas takes no lock.
func (a Admission) GuardProject(ctx context.Context, tx store.DBTX, projectID string, quota *store.ProjectQuota) error {
	if !hasRunQuota(quota) {
		return nil
	}
	project := &domain.Job{ProjectID: projectID}
	if err := store.SetAdmissionTimeouts(ctx, tx); err != nil {
		return err
	}
	if err := lockAdmissionRows(ctx, tx, project, quota); err != nil {
		return err
	}
	return a.checkRunQuotas(ctx, tx, project, quota)
}

// NeedsTransaction reports whether a count limit applies to the job.
func NeedsTransaction(job *domain.Job, quota *store.ProjectQuota) bool {
	return hasRateLimit(job) || hasRunQuota(quota)
}

func hasRateLimit(job *domain.Job) bool {
	return job != nil && job.RateLimitMax > 0 && job.RateLimitWindowSecs > 0
}

func hasRunQuota(quota *store.ProjectQuota) bool {
	return quota != nil && (quota.MaxQueuedRuns > 0 || quota.MaxExecutingRuns > 0)
}

// lockAdmissionRows locks what the limits about to be counted need: the project's
// admission lock, shared with the schedule fires, and the rows of the limits.
func lockAdmissionRows(ctx context.Context, tx store.DBTX, job *domain.Job, quota *store.ProjectQuota) error {
	if tx == nil || job == nil {
		return nil
	}
	var locks store.AdmissionLocks
	if hasRunQuota(quota) {
		locks.SettingsProjectID = job.ProjectID
	}
	if hasRateLimit(job) {
		locks.JobID = job.ID
	}
	if locks != (store.AdmissionLocks{}) {
		locks.ProjectID = job.ProjectID
	}
	return store.LockAdmission(ctx, tx, locks)
}

// CountQueued returns the project's queued and scheduled runs, counted in tx
// when there is one. In tx, which holds the admission locks, the count stops at
// limit: a lower answer is exact.
func (a Admission) CountQueued(ctx context.Context, tx store.DBTX, projectID string, limit int) (int, error) {
	if tx == nil {
		return a.Store.CountProjectQueuedRuns(ctx, projectID)
	}
	queued, _, err := store.New(tx).CountProjectAdmissionRunsUpTo(ctx, projectID, limit)
	return queued, err
}

// CountExecuting returns the project's running runs, counted in tx when there
// is one.
func (a Admission) CountExecuting(ctx context.Context, tx store.DBTX, projectID string) (int, error) {
	if tx == nil {
		return a.Store.CountProjectActiveRuns(ctx, projectID)
	}
	return store.New(tx).CountProjectActiveRuns(ctx, projectID)
}

// CountRunsSince returns the runs the job got in the last window, counted in tx when
// there is one. In tx the count stops at limit, as in CountQueued.
func (a Admission) CountRunsSince(ctx context.Context, tx store.DBTX, jobID string, window time.Duration, limit int) (int, error) {
	if tx == nil {
		return a.Store.CountRunsForJobSince(ctx, jobID, window)
	}
	return store.New(tx).CountRunsForJobSinceUpTo(ctx, jobID, window, limit)
}

// ProjectQuotaReader reads the quotas of a project, in tx.
type ProjectQuotaReader func(ctx context.Context, tx store.DBTX, projectID string) (*store.ProjectQuota, error)

// TxProjectQuotas reads the quotas of a project from its settings, in the transaction of the caller.
func TxProjectQuotas(ctx context.Context, tx store.DBTX, projectID string) (*store.ProjectQuota, error) {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	return store.New(tx).GetProjectQuota(ctx, scope)
}

// AdmitChild returns the limits a workflow step holds for the child run it starts, as a trigger does for a run
// (decision of the founder, 2026-12-15): the project's daily cost budget, and its run quotas counted in tx under
// the project's admission lock and settings row. The caller took the admission lock before it locked any run, so
// this takes no lock timeout and waits for nothing a trigger holds while it waits for a run (specs/lockorder,
// ChildStartAdmitsFirst). A child carries no priority of its own, and the job rate limit is the trigger's alone.
// At a limit it reports false: the child waits and is tried again, and the quota is never passed
// (specs/admission, ChildDecide).
func (a Admission) AdmitChild(quotas ProjectQuotaReader) store.WorkflowChildAdmit {
	return func(ctx context.Context, tx store.DBTX, projectID string) (bool, error) {
		quota, err := quotas(ctx, tx, projectID)
		if err != nil {
			return false, fmt.Errorf("read project quota: %w", err)
		}
		err = a.CheckCostBudget(ctx, projectID, quota)
		if err == nil && hasRunQuota(quota) {
			project := &domain.Job{ProjectID: projectID}
			if err = lockAdmissionRows(ctx, tx, project, quota); err == nil {
				err = a.checkRunQuotas(ctx, tx, project, quota)
			}
		}
		if errors.Is(err, ErrLimitReached) {
			return false, nil
		}
		return err == nil, err
	}
}

// guardInTx locks the counted rows, checks the limits and calls fn in tx. nested
// says that the guard runs inside the caller's transaction.
func (a Admission) guardInTx(ctx context.Context, tx store.DBTX, nested bool, job *domain.Job, quota *store.ProjectQuota, fn func(ctx context.Context, tx store.DBTX) error) error {
	if tx != nil {
		if err := store.SetAdmissionTimeouts(ctx, tx); err != nil {
			return err
		}
	}
	if err := lockAdmissionRows(ctx, tx, job, quota); err != nil {
		return err
	}
	if err := a.checkCounts(ctx, tx, job, quota); err != nil {
		return err
	}
	if err := fn(ctx, tx); err != nil {
		return err
	}
	// Inside the caller's transaction the guard is a savepoint, and the
	// timeouts it set would hold for the rest of that transaction. A failed
	// guard needs nothing: rolling back restores them.
	if nested && tx != nil {
		return store.ResetAdmissionTimeouts(ctx, tx)
	}
	return nil
}

func (a Admission) observe(ctx context.Context, path string) {
	if a.Observe != nil {
		a.Observe(ctx, path)
	}
}

// checkCounts compares the run counts with the limits. With a transaction it
// counts there, so that it sees what the lock holder before it wrote.
func (a Admission) checkCounts(ctx context.Context, tx store.DBTX, job *domain.Job, quota *store.ProjectQuota) error {
	if err := a.checkRunQuotas(ctx, tx, job, quota); err != nil {
		return err
	}
	if !hasRateLimit(job) {
		return nil
	}
	recent, err := a.CountRunsSince(ctx, tx, job.ID, time.Duration(job.RateLimitWindowSecs)*time.Second, job.RateLimitMax)
	if err != nil {
		return fmt.Errorf("evaluate job rate limit: %w", err)
	}
	if recent >= job.RateLimitMax {
		return ErrJobRateLimit
	}
	return nil
}

// checkRunQuotas compares the project's queued and running runs with its quotas.
func (a Admission) checkRunQuotas(ctx context.Context, tx store.DBTX, job *domain.Job, quota *store.ProjectQuota) error {
	checkQueued := quota != nil && quota.MaxQueuedRuns > 0
	checkExecuting := quota != nil && quota.MaxExecutingRuns > 0
	if tx != nil && checkQueued && checkExecuting {
		return checkBothRunQuotas(ctx, tx, job.ProjectID, quota)
	}
	if checkQueued {
		queued, err := a.CountQueued(ctx, tx, job.ProjectID, quota.MaxQueuedRuns)
		if err != nil {
			return fmt.Errorf("evaluate project queued quota: %w", err)
		}
		if queued >= quota.MaxQueuedRuns {
			return ErrQueuedQuota
		}
	}
	if checkExecuting {
		executing, err := a.CountExecuting(ctx, tx, job.ProjectID)
		if err != nil {
			return fmt.Errorf("evaluate project active quota: %w", err)
		}
		if executing >= quota.MaxExecutingRuns {
			return ErrExecutingQuota
		}
	}
	return nil
}

// checkBothRunQuotas counts both in one statement: it is a round trip made under
// the lock.
func checkBothRunQuotas(ctx context.Context, tx store.DBTX, projectID string, quota *store.ProjectQuota) error {
	queued, executing, err := store.New(tx).CountProjectAdmissionRunsUpTo(ctx, projectID, quota.MaxQueuedRuns)
	if err != nil {
		return fmt.Errorf("evaluate project run quotas: %w", err)
	}
	if queued >= quota.MaxQueuedRuns {
		return ErrQueuedQuota
	}
	if executing >= quota.MaxExecutingRuns {
		return ErrExecutingQuota
	}
	return nil
}
