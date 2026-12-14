package pipelines

import (
	"slices"
	"time"

	"github.com/samber/lo"

	"strait/internal/domain"
)

// CalculateExpectedCompletion computes the expected completion time for a pipeline run
// based on the critical path (longest path) through the DAG using step expected durations.
// Returns nil if no steps have expected durations configured. A step that depends
// on a step the list does not have never starts, so it adds nothing of its own.
func CalculateExpectedCompletion(steps []domain.PipelineStep, startTime time.Time) *time.Time {
	g := newStepGraph(steps)
	return expectedAfter(g, g.blockedWaits(), startTime)
}

// RecalculateExpectedCompletion updates the expected completion based on actual progress.
// It uses the remaining steps' expected durations plus the current time.
func RecalculateExpectedCompletion(
	steps []domain.PipelineStep,
	completedRefs map[string]bool,
	now time.Time,
) *time.Time {
	// A completed dependency is not among the remaining steps, so it delays none.
	g := newStepGraph(lo.Reject(steps, func(step domain.PipelineStep, _ int) bool { return completedRefs[step.StepRef] }))
	return expectedAfter(g, g.waits, now)
}

// expectedAfter is from plus the longest chain of expected durations through the
// graph, or nil when that chain takes no time. waits counts what each step waits
// for, and a step on a cycle is not followed.
func expectedAfter(g *stepGraph, waits []int, from time.Time) *time.Time {
	// finish is when each step ends, in seconds from the start of the chain.
	finish := make([]int, len(g.steps))
	for i, n := range waits {
		if n == 0 {
			finish[i] = g.steps[i].ExpectedDurationSecs
		}
	}
	for _, i := range g.walk(slices.Clone(waits), false) {
		for _, child := range g.children[i] {
			finish[child] = max(finish[child], finish[i]+g.steps[child].ExpectedDurationSecs)
		}
	}
	if len(finish) == 0 || slices.Max(finish) <= 0 {
		return nil
	}
	expected := from.Add(time.Duration(slices.Max(finish)) * time.Second)
	return &expected
}
