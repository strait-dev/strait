package access

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"
	"strait/internal/store"
)

// StartTargetStore reads what a job or workflow would run.
type StartTargetStore interface {
	GetJob(ctx context.Context, id string) (*domain.Job, error)
	GetWorkflow(ctx context.Context, id string) (*domain.Workflow, error)
	ListStepsByWorkflowVersion(ctx context.Context, workflowID string, version int) ([]domain.WorkflowStep, error)
	GetActiveCanaryDeployment(ctx context.Context, workflowID string) (*domain.CanaryDeployment, error)
}

// StartTargets decides what an environment-scoped key may start.
type StartTargets struct {
	Store StartTargetStore
}

// CheckEnvironment refuses, with ErrForbidden, a target that would run anything
// outside the actor's environment. An actor bound to no environment is not
// checked.
//
// A job is in its own environment. A workflow has none, so it is in the actor's
// environment only when it runs at least one job and every job it can run is
// there: step and compensation jobs of every version a start can pick, and the
// same for its sub-workflows. A missing target is refused. A lookup that fails
// is ErrUnavailable.
func (t StartTargets) CheckEnvironment(ctx context.Context, actor Actor, targetType, targetID string) error {
	if actor.EnvironmentID == "" {
		return nil
	}
	walk := startWalk{store: t.Store, environmentID: actor.EnvironmentID, seen: map[string]bool{}}
	var err error
	switch targetType {
	case "job":
		err = walk.job(ctx, targetID)
	case "workflow":
		err = walk.workflow(ctx, targetID)
		if err == nil && walk.jobs == 0 {
			err = startOutsideEnvironment()
		}
	default:
		err = startOutsideEnvironment()
	}
	return err
}

type startWalk struct {
	store         StartTargetStore
	environmentID string
	// seen holds the workflows already walked, so a cycle ends.
	seen map[string]bool
	jobs int
}

func (w *startWalk) job(ctx context.Context, id string) error {
	job, err := w.store.GetJob(ctx, id)
	switch {
	case errors.Is(err, store.ErrJobNotFound):
		return startOutsideEnvironment()
	case err != nil:
		return startCheckFailed(fmt.Errorf("get job %s: %w", id, err))
	case job == nil || job.EnvironmentID != w.environmentID:
		return startOutsideEnvironment()
	}
	w.jobs++
	return nil
}

func (w *startWalk) workflow(ctx context.Context, id string) error {
	if w.seen[id] {
		return nil
	}
	w.seen[id] = true

	wf, err := w.store.GetWorkflow(ctx, id)
	switch {
	case errors.Is(err, store.ErrWorkflowNotFound):
		return startOutsideEnvironment()
	case err != nil:
		return startCheckFailed(fmt.Errorf("get workflow %s: %w", id, err))
	case wf == nil:
		return startOutsideEnvironment()
	}

	versions := []int{wf.Version}
	canary, err := w.store.GetActiveCanaryDeployment(ctx, id)
	switch {
	case errors.Is(err, domain.ErrCanaryNotFound):
	case err != nil:
		return startCheckFailed(fmt.Errorf("get canary of workflow %s: %w", id, err))
	case canary != nil:
		for _, version := range []int{canary.SourceVersion, canary.TargetVersion} {
			if version > 0 && version != wf.Version {
				versions = append(versions, version)
			}
		}
	}

	for _, version := range versions {
		steps, err := w.store.ListStepsByWorkflowVersion(ctx, id, version)
		if err != nil {
			return startCheckFailed(fmt.Errorf("list steps of workflow %s version %d: %w", id, version, err))
		}
		for i := range steps {
			if err := w.step(ctx, &steps[i]); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *startWalk) step(ctx context.Context, step *domain.WorkflowStep) error {
	for _, jobID := range []string{step.JobID, step.CompensationJobID} {
		if jobID == "" {
			continue
		}
		if err := w.job(ctx, jobID); err != nil {
			return err
		}
	}
	if step.SubWorkflowID == "" {
		return nil
	}
	return w.workflow(ctx, step.SubWorkflowID)
}

func startOutsideEnvironment() error {
	return deny(ErrForbidden, "the key's environment does not cover this target")
}

func startCheckFailed(cause error) error {
	return denyCause(ErrUnavailable, "the target's environment could not be checked", cause)
}
