package pipelines

import (
	"context"
	"errors"
	"fmt"
	"time"

	"strait/internal/domain"
)

// childRoomRetry is how long a step whose child pipeline is at its run limit waits before it asks again.
const childRoomRetry = 10 * time.Second

// unstartableError says that the definition or the data of a step keeps it from starting, so trying again
// changes nothing and the step fails. Any other error of a start rolls the transition back, and it is tried
// again. Whoever returns one has written nothing but the status of the step.
type unstartableError struct{ err error }

func (e *unstartableError) Error() string { return e.err.Error() }
func (e *unstartableError) Unwrap() error { return e.err }

// unstartable marks err as an unstartableError. A nil err stays nil.
func unstartable(err error) error {
	if err == nil {
		return nil
	}
	return &unstartableError{err: err}
}

func isUnstartable(err error) bool {
	_, ok := errors.AsType[*unstartableError](err)
	return ok
}

// failUnstarted returns the end of a ready step that cause keeps from starting. The caller finishes it, so
// its failure policy applies. A step fails from waiting, so a pending one waits first.
func (s *StepCallback) failUnstarted(
	ctx context.Context, wc *wfCtx, stepRun domain.PipelineStepRun, cause error,
) (finishedStep, error) {
	if err := s.holdPending(ctx, wc, &stepRun); err != nil {
		return finishedStep{}, err
	}
	s.logger.WarnContext(ctx, "pipeline step cannot start",
		"pipeline_run_id", wc.run.ID, "step_ref", stepRun.StepRef, "error", cause)
	now := time.Now()
	stepRun.Status, stepRun.Error, stepRun.FinishedAt = domain.StepFailed, cause.Error(), &now
	return finishedStep{wc: wc, step: stepRun, from: domain.StepWaiting}, nil
}

// waitForChildRoom leaves a step waiting whose child pipeline is at its run limit, and sets the timer that
// tries its start again.
func (s *StepCallback) waitForChildRoom(
	ctx context.Context, wc *wfCtx, stepRun *domain.PipelineStepRun, ready *readySteps, cause error,
) error {
	if _, held := ready.held[stepRun.ID]; !held && !ready.again {
		s.recordDecision(ctx, stepRun, "concurrency", "wait", "child pipeline is at max_concurrent_runs", nil)
	}
	if err := s.holdPending(ctx, wc, stepRun); err != nil {
		return err
	}
	if err := s.store.RetryStepAdvances(ctx, []string{stepRun.ID}, 0, cause.Error(), childRoomRetry); err != nil {
		return fmt.Errorf("wait for room for the child of step %s: %w", stepRun.StepRef, err)
	}
	return nil
}

// holdPending moves a ready step that does not start from pending to waiting.
func (s *StepCallback) holdPending(ctx context.Context, wc *wfCtx, stepRun *domain.PipelineStepRun) error {
	if stepRun.Status != domain.StepPending {
		return nil
	}
	if err := s.engine.setStepRunStatus(ctx, wc.run.ProjectID, stepRun.ID, domain.StepWaiting, nil); err != nil {
		return fmt.Errorf("hold step %s: %w", stepRun.StepRef, err)
	}
	stepRun.Status = domain.StepWaiting
	return nil
}
