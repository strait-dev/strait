package pipelines

import (
	"slices"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
)

// stepDuration is how long a step is expected to take: what past runs took when
// typical knows it, and what the definition expects otherwise.
func stepDuration(step *domain.PipelineStep, typical map[string]time.Duration) time.Duration {
	if took, ok := typical[step.StepRef]; ok {
		return min(max(took, 0), maxSimulatedStep)
	}
	return clampedSeconds(step.ExpectedDurationSecs)
}

func clampedSeconds(secs int) time.Duration {
	return time.Duration(min(max(secs, 0), int(maxSimulatedStep/time.Second))) * time.Second
}

// ExpectedCompletion is when a running pipeline run should end: now plus the longest
// path through the steps that have not ended, less what a running step has already
// used. stepRuns holds every step of the run: a step of the definition with none was
// left out when the run was triggered. It is nil for a run that is not running, and when
// nothing is known about the time its steps take.
func ExpectedCompletion(
	run *domain.PipelineRun,
	steps []domain.PipelineStep,
	stepRuns []domain.PipelineStepRun,
	typical map[string]time.Duration,
	now time.Time,
) *time.Time {
	if run.Status != domain.WfStatusRunning || run.Held() {
		return nil
	}
	byRef := lo.KeyBy(stepRuns, func(sr domain.PipelineStepRun) string { return sr.StepRef })
	// A step that ended is not among the remaining ones, so it delays none. One that
	// can never start, behind a dependency no step has, is left out too.
	startable := newStepGraph(steps).topoOrder()
	remaining := make([]domain.PipelineStep, 0, len(startable))
	for _, i := range startable {
		if sr, ok := byRef[steps[i].StepRef]; ok && !sr.Status.IsTerminal() {
			remaining = append(remaining, steps[i])
		}
	}
	g := newStepGraph(remaining)
	return expectedAfter(g, now, func(step *domain.PipelineStep) time.Duration {
		took := stepDuration(step, typical)
		if sr, ok := byRef[step.StepRef]; ok && sr.StartedAt != nil {
			return max(took-max(now.Sub(*sr.StartedAt), 0), 0)
		}
		return took
	})
}

// expectedAfter is from plus the longest chain of durations through the graph, or
// nil when that chain takes no time. A step on a cycle is not followed.
func expectedAfter(g *stepGraph, from time.Time, took func(*domain.PipelineStep) time.Duration) *time.Time {
	// finish is when each step ends, from the start of the chain.
	finish := make([]time.Duration, len(g.steps))
	for i, n := range g.waits {
		if n == 0 {
			finish[i] = took(&g.steps[i])
		}
	}
	for _, i := range g.walk(slices.Clone(g.waits), false) {
		for _, child := range g.children[i] {
			finish[child] = max(finish[child], finish[i]+took(&g.steps[child]))
		}
	}
	if len(finish) == 0 || slices.Max(finish) <= 0 {
		return nil
	}
	expected := from.Add(slices.Max(finish))
	return &expected
}
