package worker

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// ChainRunStore reads a finished run and the job it ran.
type ChainRunStore interface {
	// GetRun reads the run a relay claim names, before its project is known.
	GetRun(ctx context.Context, id string) (*domain.JobRun, error)
	GetJobScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.Job, error)
	GetJobAtVersionScoped(ctx context.Context, scope store.ProjectScope, jobID string, version int) (*domain.Job, error)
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
	return c.ChainRun(ctx, ended.ID)
}

// ChainRun starts what the run with this id chains to, from the run as it is stored. It returns nil
// once the chain is done: started, refused for good, or owed to nothing, and then it deletes the run's
// record of the chain. It returns an error when a start may succeed if tried again, and leaves the
// record. A start claims a key per ended run, so calling it again for a run whose chain started
// starts nothing more.
func (c *ChainingCallback) ChainRun(ctx context.Context, runID string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), chainTimeout)
	defer cancel()

	// The stored run has the result and the error that the chained run is given.
	run, err := c.runs.GetRun(ctx, runID)
	if err != nil {
		return fmt.Errorf("chain finished run: %w", err)
	}
	if run == nil {
		// The record of a run that is gone is deleted by the relay's claim.
		return nil
	}
	if run.Status != domain.RunStateCompleted && !run.Status.IsFailure() {
		c.trigger.finish(ctx, run)
		return nil
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	if err != nil {
		return fmt.Errorf("chain finished run: %w", err)
	}
	job, err := c.runs.GetJobScoped(ctx, scope, run.JobID)
	if err != nil {
		return fmt.Errorf("chain finished run: %w", err)
	}
	if job != nil && job.Version != run.JobVersion {
		job, err = c.runs.GetJobAtVersionScoped(ctx, scope, run.JobID, run.JobVersion)
		if err != nil {
			return fmt.Errorf("chain finished run: %w", err)
		}
	}
	if run.Status == domain.RunStateCompleted {
		err = c.trigger.TriggerOnComplete(ctx, run, job, run.Result)
	} else {
		err = c.trigger.TriggerOnFailure(ctx, run, job, run.Error)
	}
	if err != nil {
		return err
	}
	c.trigger.finish(ctx, run)
	return nil
}
