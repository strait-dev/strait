package pipelines

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// The mock stores answer the transition's locked reads and set-based writes with
// the same hooks their single-row methods use. What ResolveStepRuns does in SQL
// is covered against Postgres in transition_integration_test.go.

// depResult scripts a dependent whose count a finished step raised.
type depResult struct {
	StepRunID     string
	StepRef       string
	DepsCompleted int
	DepsRequired  int
}

type pipelineRunReader interface {
	GetPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error)
}

// lockedRuns reads the runs through get. A mock with no run hook has every run
// running.
func lockedRuns(ctx context.Context, reader pipelineRunReader, hooked bool, ids []string) ([]domain.PipelineRun, error) {
	runs := make([]domain.PipelineRun, 0, len(ids))
	for _, id := range ids {
		if !hooked {
			runs = append(runs, domain.PipelineRun{ID: id, Status: domain.WfStatusRunning})
			continue
		}
		run, err := reader.GetPipelineRun(ctx, id)
		if err != nil {
			return nil, err
		}
		if run != nil {
			locked := *run
			if locked.ID == "" {
				locked.ID = id
			}
			runs = append(runs, locked)
		}
	}
	return runs, nil
}

type stepRunWriter interface {
	UpdateStepRunStatus(ctx context.Context, id string, status domain.StepRunStatus, fields map[string]any) error
}

func startStepRuns(ctx context.Context, writer stepRunWriter, stepRunIDs, jobRunIDs []string, startedAt time.Time) error {
	for i, id := range stepRunIDs {
		if err := writer.UpdateStepRunStatus(ctx, id, domain.StepRunning, map[string]any{
			"job_run_id": jobRunIDs[i],
			"started_at": startedAt,
		}); err != nil {
			return err
		}
	}
	return nil
}

// The engine locks a run it has just created, so a hook that does not describe
// that run leaves it running.
func (m *mockEngineStore) LockPipelineRuns(ctx context.Context, ids []string) ([]domain.PipelineRun, error) {
	runs := make([]domain.PipelineRun, 0, len(ids))
	for _, id := range ids {
		found, err := lockedRuns(ctx, m, m.getPipelineRunFn != nil, []string{id})
		if err != nil {
			return nil, err
		}
		// A test whose read answers with another run, as a retry's does with the
		// original, locks a run that was just stored.
		if len(found) == 0 || (found[0].ID != "" && found[0].ID != id) {
			found = []domain.PipelineRun{{ID: id, Status: domain.WfStatusRunning}}
		}
		runs = append(runs, found...)
	}
	return runs, nil
}

func (m *mockEngineStore) StartStepRuns(ctx context.Context, stepRunIDs, jobRunIDs []string, startedAt time.Time) error {
	return startStepRuns(ctx, m, stepRunIDs, jobRunIDs, startedAt)
}

func (m *mockCallbackStore) LockPipelineRuns(ctx context.Context, ids []string) ([]domain.PipelineRun, error) {
	return lockedRuns(ctx, m, m.getPipelineRunFn != nil, ids)
}

func (m *mockCallbackStore) lockedStep(ctx context.Context, step *domain.PipelineStepRun, err error) (*domain.PipelineRun, *domain.PipelineStepRun, error) {
	if err != nil || step == nil {
		return nil, nil, err
	}
	runs, err := m.LockPipelineRuns(ctx, []string{step.PipelineRunID})
	if err != nil || len(runs) == 0 {
		return nil, nil, err
	}
	locked := *step
	return &runs[0], &locked, nil
}

func (m *mockCallbackStore) LockPipelineStep(ctx context.Context, stepRunID string) (*domain.PipelineRun, *domain.PipelineStepRun, error) {
	step, err := m.GetPipelineStepRun(ctx, stepRunID)
	return m.lockedStep(ctx, step, err)
}

func (m *mockCallbackStore) LockPipelineStepByJobRunID(ctx context.Context, jobRunID string) (*domain.PipelineRun, *domain.PipelineStepRun, error) {
	step, err := m.GetStepRunByJobRunID(ctx, jobRunID)
	return m.lockedStep(ctx, step, err)
}

func (m *mockCallbackStore) ResolveStepRuns(ctx context.Context, steps []store.StepResolution) (map[string]*store.StepAdvance, error) {
	advances := make(map[string]*store.StepAdvance, 1)
	for i := range steps {
		step := &steps[i]
		if step.From != step.Status {
			fields := map[string]any{}
			if step.FinishedAt != nil {
				fields["finished_at"] = *step.FinishedAt
			}
			if len(step.Output) > 0 {
				fields["output"] = step.Output
			}
			if step.Error != "" {
				fields["error"] = step.Error
			}
			if err := m.UpdateStepRunStatus(ctx, step.StepRunID, step.Status, fields); err != nil {
				return nil, err
			}
		}
		if err := m.countStep(ctx, *step); err != nil {
			return nil, err
		}
		advance := advances[step.PipelineRunID]
		if advance == nil {
			// A mock that describes no run has nothing to complete.
			advance = &store.StepAdvance{Open: m.getPipelineRunFn == nil}
			advances[step.PipelineRunID] = advance
		}
		advance.Resolved = append(advance.Resolved, step.StepRunID)
	}
	for runID, advance := range advances {
		running, err := m.ListRunningStepRunsByPipelineRun(ctx, runID, 10000)
		if err != nil {
			return nil, err
		}
		for i := range running {
			sr := &running[i]
			if sr.Status == domain.StepRunning {
				advance.Running = append(advance.Running, sr.StepRef)
			}
		}
		if advance.Ready, err = m.ListRunnableStepRunsByPipelineRun(ctx, runID, 10000); err != nil {
			return nil, err
		}
	}
	return advances, nil
}

func (m *mockCallbackStore) countStep(ctx context.Context, step store.StepResolution) error {
	var hook func(context.Context, string, string) ([]depResult, error)
	switch {
	case step.Status == domain.StepCompleted || step.Status == domain.StepSkipped:
		hook = m.incrementStepDepsFn
	case step.Status == domain.StepFailed && len(step.Dependents) > 0:
		hook = m.incrementStepDepsIncludingFailedFn
	}
	if hook == nil {
		return nil
	}
	_, err := hook(ctx, step.PipelineRunID, step.StepRef)
	return err
}

func (m *mockCallbackStore) ListUncountedStepRuns(ctx context.Context, pipelineRunID string) ([]domain.PipelineStepRun, error) {
	steps, err := m.ListStepRunsByPipelineRun(ctx, pipelineRunID, 10000, nil)
	if err != nil {
		return nil, err
	}
	var ended []domain.PipelineStepRun
	for i := range steps {
		sr := &steps[i]
		if sr.Status.IsTerminal() {
			ended = append(ended, *sr)
		}
	}
	return ended, nil
}

// The helpers below drive one part of a transition with a run the test builds,
// for tests that check what that part decides.

func (s *StepCallback) scheduleRunnableSteps(
	ctx context.Context,
	wfRun *domain.PipelineRun,
	steps []domain.PipelineStep,
	statuses map[string]domain.StepRunStatus,
	running, runnable []domain.PipelineStepRun,
) error {
	d := newDefinition(steps)
	wc := &wfCtx{run: wfRun, steps: d.steps, stepByRef: d.stepByRef, stepIndex: d.stepIndex, dependents: d.dependents}
	ready := readySteps{candidates: runnable, statuses: statuses}
	for i := range running {
		sr := &running[i]
		if sr.Status == domain.StepRunning {
			ready.running = append(ready.running, sr.StepRef)
		}
	}
	var jobs []jobStepStart
	skipped, err := s.startReady(ctx, wc, ready, &jobs)
	if err != nil {
		return err
	}
	if err := s.engine.startJobSteps(ctx, jobs); err != nil {
		return err
	}
	return s.finishSteps(ctx, skipped)
}

func (s *StepCallback) handleFailedStep(ctx context.Context, stepRun *domain.PipelineStepRun, wc *wfCtx) error {
	return s.finishSteps(ctx, []finishedStep{{wc: wc, step: *stepRun, from: stepRun.Status}})
}

func (s *StepCallback) fanInAndStartReadyChildren(ctx context.Context, stepRun *domain.PipelineStepRun, wc *wfCtx, _ bool) error {
	return s.handleFailedStep(ctx, stepRun, wc)
}

func (s *StepCallback) loadStepDefinitions(ctx context.Context, wfRun *domain.PipelineRun) ([]domain.PipelineStep, error) {
	d, err := s.loadDefinition(ctx, wfRun)
	if err != nil {
		return nil, err
	}
	return d.steps, nil
}
