// Package deadletter decides when work is dead-lettered and how many dead letters
// are kept. Every queue that gives work up asks it.
package deadletter

import (
	"context"
	"fmt"
	"log/slog"

	"strait/internal/domain"
)

// Policy is what happens when a run dead-letter cap is full.
type Policy string

const (
	// DropOldest hides the job's oldest dead letter to make room.
	DropOldest Policy = "drop_oldest"
	// Reject refuses new triggers, and ends a run failed instead of dead-lettering it.
	Reject Policy = "reject"
)

// Limits are the run dead-letter caps. A maximum of zero or less is no cap, and a
// policy other than Reject is DropOldest.
type Limits struct {
	MaxPerJob     int
	MaxPerProject int
	Policy        Policy
}

// Counter counts the dead letters a cap is compared with: those still in the queue.
type Counter interface {
	DLQDepth(ctx context.Context, projectID, jobID string) (int, error)
	DLQDepthByProject(ctx context.Context, projectID string) (int, error)
}

// Store counts dead letters and makes room for them.
type Store interface {
	Counter
	MaskOldestDLQRow(ctx context.Context, projectID, jobID string) (string, error)
	// DLQDepths is DLQDepth and DLQDepthByProject for many scopes in one statement.
	DLQDepths(ctx context.Context, scopes []domain.DLQScope) (domain.DLQCounts, error)
	// MaskDLQOverflow hides each scope's oldest dead letters, up to the number given
	// for it.
	MaskDLQOverflow(ctx context.Context, drop map[domain.DLQScope]int) (int64, error)
}

const (
	scopeJob     = "per_job"
	scopeProject = "per_project"
)

// full returns the scope of the cap that is full and its depth, or an empty scope
// while there is room.
func (l Limits) full(ctx context.Context, counter Counter, projectID, jobID string) (string, int, error) {
	if l.MaxPerJob > 0 {
		depth, err := counter.DLQDepth(ctx, projectID, jobID)
		if err != nil {
			return "", 0, fmt.Errorf("count job dead letters: %w", err)
		}
		if depth >= l.MaxPerJob {
			return scopeJob, depth, nil
		}
	}
	if l.MaxPerProject > 0 {
		depth, err := counter.DLQDepthByProject(ctx, projectID)
		if err != nil {
			return "", 0, fmt.Errorf("count project dead letters: %w", err)
		}
		if depth >= l.MaxPerProject {
			return scopeProject, depth, nil
		}
	}
	return "", 0, nil
}

// RefusesTrigger reports whether a new run of the job is refused. Only the Reject
// policy refuses, so under any other nothing is counted.
func (l Limits) RefusesTrigger(ctx context.Context, counter Counter, projectID, jobID string) (bool, error) {
	if l.Policy != Reject {
		return false, nil
	}
	scope, _, err := l.full(ctx, counter, projectID, jobID)
	return scope != "", err
}

// Run names a run that has no attempt left.
type Run struct {
	ProjectID string
	JobID     string
	RunID     string
}

// Cap applies the run dead-letter caps to runs that have no attempt left. A nil
// *Cap dead-letters every run.
type Cap struct {
	store  Store
	limits Limits
	logger *slog.Logger
}

// NewCap returns the caps over store. A nil logger takes the default one.
func NewCap(store Store, limits Limits, logger *slog.Logger) *Cap {
	if logger == nil {
		logger = slog.Default()
	}
	return &Cap{store: store, limits: limits, logger: logger}
}

// In returns the cap counting and hiding through store, so that it takes part in
// the caller's transaction.
func (c *Cap) In(store Store) *Cap {
	if c == nil {
		return nil
	}
	bound := *c
	bound.store = store
	return &bound
}

// Target returns the state a run with no attempt left ends in, and the error to
// record on it. Under the Reject policy a full queue ends the run failed, with the
// overflow stated in its error. A check that fails dead-letters the run: losing
// the cap is better than losing the run's end.
//
// The count and the transition that follows are not one step, so runs that end
// together can pass a cap by as many as there are of them.
func (c *Cap) Target(ctx context.Context, run Run, runError string) (domain.RunStateName, string) {
	if c == nil {
		return domain.RunStateDeadLetter, runError
	}
	scope, depth, err := c.limits.full(ctx, c.store, run.ProjectID, run.JobID)
	if err != nil {
		c.failedOpen(run, err)
		return domain.RunStateDeadLetter, runError
	}
	if scope == "" {
		return domain.RunStateDeadLetter, runError
	}
	if c.limits.Policy == Reject {
		c.logger.Warn("dlq overflow: rejecting", "run_id", run.RunID, "project_id", run.ProjectID,
			"job_id", run.JobID, "scope", scope, "depth", depth)
		return TurnedAway(runError)
	}
	masked, err := c.store.MaskOldestDLQRow(ctx, run.ProjectID, run.JobID)
	if err != nil {
		c.failedOpen(run, err)
		return domain.RunStateDeadLetter, runError
	}
	if masked != "" {
		c.logger.Info("dlq overflow: dropped oldest row", "project_id", run.ProjectID, "job_id", run.JobID,
			"masked_id", masked, "scope", scope, "depth", depth)
	}
	return domain.RunStateDeadLetter, runError
}

func (c *Cap) failedOpen(run Run, err error) {
	c.logger.Warn("dlq cap check failed; allowing dead-letter transition",
		"run_id", run.RunID, "project_id", run.ProjectID, "job_id", run.JobID, "error", err)
}

// TurnedAway returns the state and error of a run a full queue does not take.
func TurnedAway(runError string) (domain.RunStateName, string) {
	return domain.RunStateFailed, "dlq overflow: cap reached before dead-lettering run: " + runError
}

const (
	// OutboxAttempts is how often the relay tries an event before it gives it up.
	OutboxAttempts = 10
	// AuditReclaimAttempts is the replay limit of an audit dead letter when the
	// configured one is negative.
	AuditReclaimAttempts = 10
	// SIEMFailureCapacity is how many events the SIEM drain keeps after it gave up
	// delivering them; the oldest goes first.
	SIEMFailureCapacity = 1024
)

// Exhausted reports whether a delivery tried attempts times has used its limit,
// and so is dead.
func Exhausted(attempts, limit int) bool { return attempts >= limit }

// ReclaimAbandoned reports whether an audit dead letter that failed attempts times
// is no longer replayed. A limit of zero never abandons one.
func ReclaimAbandoned(attempts, limit int) bool {
	if limit < 0 {
		limit = AuditReclaimAttempts
	}
	return limit > 0 && Exhausted(attempts, limit)
}
