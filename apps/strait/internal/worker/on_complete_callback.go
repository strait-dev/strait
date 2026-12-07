package worker

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"
)

// ChainRunStore reads a finished run and the job it ran.
type ChainRunStore interface {
	GetRun(ctx context.Context, id string) (*domain.JobRun, error)
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	GetJobAtVersion(ctx context.Context, jobID string, version int) (*domain.Job, error)
}

// ChainingCallback starts what a run chains to when it ends outside an
// executor: reported by its own code, or ended by a sweep. An executor chains
// the runs it ends itself, so it must not be given this callback.
type ChainingCallback struct {
	next    WorkflowCallback
	runs    ChainRunStore
	trigger *OnCompleteTrigger
}

var _ WorkflowCallback = (*ChainingCallback)(nil)

// NewChainingCallback returns a callback that calls next and then chains.
func NewChainingCallback(next WorkflowCallback, runs ChainRunStore, trigger *OnCompleteTrigger) *ChainingCallback {
	return &ChainingCallback{next: next, runs: runs, trigger: trigger}
}

// OnJobRunTerminal passes the run on and then starts what it chains to. The
// first does not depend on the second.
func (c *ChainingCallback) OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error {
	var err error
	if c.next != nil {
		err = c.next.OnJobRunTerminal(ctx, run)
	}
	return errors.Join(err, c.chain(ctx, run))
}

func (c *ChainingCallback) chain(ctx context.Context, ended *domain.JobRun) error {
	if ended == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), chainTimeout)
	defer cancel()

	// The stored run has the result and the error that the chained run is given.
	run, err := c.runs.GetRun(ctx, ended.ID)
	if err != nil {
		return fmt.Errorf("chain finished run: %w", err)
	}
	if run == nil || (run.Status != domain.RunStateCompleted && !run.Status.IsFailure()) {
		return nil
	}
	job, err := c.runs.GetJob(ctx, run.JobID)
	if err != nil {
		return fmt.Errorf("chain finished run: %w", err)
	}
	if job != nil && job.Version != run.JobVersion {
		job, err = c.runs.GetJobAtVersion(ctx, run.JobID, run.JobVersion)
		if err != nil {
			return fmt.Errorf("chain finished run: %w", err)
		}
	}
	if run.Status == domain.RunStateCompleted {
		c.trigger.MaybeTrigger(ctx, run, job, run.Result)
		return nil
	}
	c.trigger.MaybeTriggerOnFailure(ctx, run, job, run.Error)
	return nil
}
