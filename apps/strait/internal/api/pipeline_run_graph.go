package api

import (
	"slices"
	"time"

	"strait/internal/domain"
	"strait/internal/pipelines"
)

func estimatePipelineCriticalPath(steps []domain.PipelineStep, runByRef map[string]domain.PipelineStepRun, now time.Time) (criticalPath []string, estimatedMS, leftMS int64) {
	if len(steps) == 0 {
		return nil, 0, 0
	}

	stepIndex := make(map[string]int, len(steps))
	for i := range steps {
		stepIndex[steps[i].StepRef] = i
	}

	longestByStep, remainingByStep, prev := longestStepPaths(steps, stepIndex, runByRef, now)

	pathEnd, pathDistance := longestPathEnd(steps, longestByStep)

	path := make([]string, 0, len(steps))
	for stepIdx := pathEnd; stepIdx >= 0; stepIdx = prev[stepIdx] {
		path = append(path, steps[stepIdx].StepRef)
	}
	slices.Reverse(path)

	remainingMS := int64(0)
	for _, ref := range path {
		remainingMS += remainingByStep[stepIndex[ref]]
	}
	return path, pathDistance, remainingMS
}

// longestStepPaths walks the steps in dependency order. For each it returns the
// longest time to its end, the time it still needs, and the parent on that
// longest path or -1.
func longestStepPaths(steps []domain.PipelineStep, stepIndex map[string]int, runByRef map[string]domain.PipelineStepRun, now time.Time) (longestByStep, remainingByStep []int64, prev []int) {
	prev = make([]int, len(steps))
	for i := range prev {
		prev[i] = -1
	}
	longestByStep = make([]int64, len(steps))
	remainingByStep = make([]int64, len(steps))
	for _, stepIdx := range pipelines.DependencyOrder(steps) {
		step := &steps[stepIdx]
		stepRun := runByRef[step.StepRef]
		totalEstimateMS, remainingMS := estimateStepTiming(step, stepRun, now)
		remainingByStep[stepIdx] = remainingMS

		bestParentIdx := -1
		bestParentDistance := int64(0)
		for _, dep := range step.DependsOn {
			depIdx, ok := stepIndex[dep]
			if !ok {
				continue
			}
			distance := longestByStep[depIdx]
			if distance > bestParentDistance {
				bestParentDistance = distance
				bestParentIdx = depIdx
			}
		}
		prev[stepIdx] = bestParentIdx
		longestByStep[stepIdx] = bestParentDistance + totalEstimateMS
	}
	return longestByStep, remainingByStep, prev
}

// longestPathEnd is the step the longest path ends on, the first by ref among
// equals, and that path's length.
func longestPathEnd(steps []domain.PipelineStep, longestByStep []int64) (end int, length int64) {
	pathEnd := -1
	pathDistance := int64(0)
	for stepIdx, distance := range longestByStep {
		if distance > pathDistance || (distance == pathDistance && (pathEnd < 0 || steps[stepIdx].StepRef < steps[pathEnd].StepRef)) {
			pathEnd = stepIdx
			pathDistance = distance
		}
	}
	return pathEnd, pathDistance
}

func estimateStepTiming(step *domain.PipelineStep, stepRun domain.PipelineStepRun, now time.Time) (estimateMS, usedMS int64) {
	totalEstimateMS := int64(0)
	if step.TimeoutSecsOverride > 0 {
		totalEstimateMS = int64(step.TimeoutSecsOverride) * 1000
	}

	spentMS := int64(0)
	if stepRun.StartedAt != nil {
		spentMS = now.Sub(*stepRun.StartedAt).Milliseconds()
		spentMS = max(spentMS, 0)
	}
	if stepRun.StartedAt != nil && stepRun.FinishedAt != nil {
		actualMS := stepRun.FinishedAt.Sub(*stepRun.StartedAt).Milliseconds()
		actualMS = max(actualMS, 0)
		spentMS = actualMS
		totalEstimateMS = actualMS
	}
	if totalEstimateMS == 0 {
		totalEstimateMS = spentMS
	}
	if stepRun.Status.IsTerminal() {
		return totalEstimateMS, totalEstimateMS
	}
	if spentMS > totalEstimateMS {
		spentMS = totalEstimateMS
	}
	if totalEstimateMS == 0 {
		return 0, 0
	}
	return totalEstimateMS, totalEstimateMS - spentMS
}
