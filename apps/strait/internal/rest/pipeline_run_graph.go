package rest

import (
	"hash/maphash"
	"slices"
	"time"

	"strait/internal/domain"
	"strait/internal/pipelines"
)

const stepIndexMinSlots = 8

// stepIndexTable maps each step ref to its last position without allocating
// a map entry for every step.
type stepIndexTable struct {
	steps     []domain.PipelineStep
	slots     []int
	seed      maphash.Seed
	duplicate bool
}

func newStepIndexTable(steps []domain.PipelineStep) *stepIndexTable {
	slots := stepIndexMinSlots
	for slots < len(steps)+len(steps)/2 {
		slots *= 2
	}
	return &stepIndexTable{
		steps: steps,
		slots: make([]int, slots),
		seed:  maphash.MakeSeed(),
	}
}

func (t *stepIndexTable) find(ref string) (int, bool) {
	mask := uint64(len(t.slots) - 1) //nolint:gosec // slots is at least one and fits the mask
	for pos := maphash.String(t.seed, ref) & mask; ; pos = (pos + 1) & mask {
		entry := t.slots[pos]
		if entry == 0 {
			return 0, false
		}
		idx := entry - 1
		if t.steps[idx].StepRef == ref {
			return idx, true
		}
	}
}

func (t *stepIndexTable) set(idx int) {
	ref := t.steps[idx].StepRef
	mask := uint64(len(t.slots) - 1) //nolint:gosec // slots is at least one and fits the mask
	for pos := maphash.String(t.seed, ref) & mask; ; pos = (pos + 1) & mask {
		entry := t.slots[pos]
		if entry == 0 {
			t.slots[pos] = idx + 1
			return
		}
		if t.steps[entry-1].StepRef == ref {
			t.duplicate = true
			t.slots[pos] = idx + 1
			return
		}
	}
}

// listedDependencyOrder reuses the step index to recognize a list that already
// puts every dependency first. Any other list falls back to workflow's graph
// walk.
func listedDependencyOrder(steps []domain.PipelineStep, index *stepIndexTable) ([]int, bool) {
	if index.duplicate {
		return nil, false
	}
	for i := range steps {
		for _, dep := range steps[i].DependsOn {
			depIdx, ok := index.find(dep)
			if !ok || depIdx >= i {
				return nil, false
			}
		}
	}
	order := make([]int, len(steps))
	for i := range order {
		order[i] = i
	}
	return order, true
}

func estimatePipelineCriticalPath(steps []domain.PipelineStep, runByRef map[string]domain.PipelineStepRun, now time.Time) (criticalPath []string, estimatedMS, leftMS int64) {
	if len(steps) == 0 {
		return nil, 0, 0
	}

	stepIndex := newStepIndexTable(steps)
	for i := range steps {
		stepIndex.set(i)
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
		stepIdx, _ := stepIndex.find(ref)
		remainingMS += remainingByStep[stepIdx]
	}
	return path, pathDistance, remainingMS
}

// longestStepPaths walks the steps in dependency order. For each it returns the
// longest time to its end, the time it still needs, and the parent on that
// longest path or -1.
func longestStepPaths(steps []domain.PipelineStep, stepIndex *stepIndexTable, runByRef map[string]domain.PipelineStepRun, now time.Time) (longestByStep, remainingByStep []int64, prev []int) {
	prev = make([]int, len(steps))
	for i := range prev {
		prev[i] = -1
	}
	longestByStep = make([]int64, len(steps))
	remainingByStep = make([]int64, len(steps))
	order, listed := listedDependencyOrder(steps, stepIndex)
	if !listed {
		order = pipelines.DependencyOrder(steps)
	}
	for _, stepIdx := range order {
		step := &steps[stepIdx]
		stepRun := runByRef[step.StepRef]
		totalEstimateMS, remainingMS := estimateStepTiming(step, stepRun, now)
		remainingByStep[stepIdx] = remainingMS

		bestParentIdx := -1
		bestParentDistance := int64(0)
		for _, dep := range step.DependsOn {
			depIdx, ok := stepIndex.find(dep)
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
