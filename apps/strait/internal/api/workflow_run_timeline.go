package api

import (
	"sort"
	"time"

	"strait/internal/domain"
)

type workflowTimelineWindow struct {
	start time.Time
	end   time.Time
	ref   string
}

func buildWorkflowRunTimeline(run *domain.WorkflowRun, stepRuns []domain.WorkflowStepRun, now time.Time) domain.TimelineResponse {
	sortStepRunsByStart(stepRuns)

	windows := timelineWindows(stepRuns, now)
	parallelMap, criticalRefs := buildWorkflowTimelineRelationships(windows)
	waitTracker := newWorkflowTimelineWaitTracker(stepRuns)

	timelineSteps := make([]domain.TimelineStep, 0, len(stepRuns))
	for i := range stepRuns {
		sr := &stepRuns[i]
		ts := domain.TimelineStep{
			StepRunID:      sr.ID,
			StepRef:        sr.StepRef,
			Status:         string(sr.Status),
			StartedAt:      sr.StartedAt,
			FinishedAt:     sr.FinishedAt,
			DurationMs:     elapsedMillis(sr.StartedAt, sr.FinishedAt, now),
			ParallelWith:   parallelMap[sr.StepRef],
			OnCriticalPath: criticalRefs[sr.StepRef],
			WaitMs:         waitTracker.waitBefore(sr.StartedAt),
		}
		timelineSteps = append(timelineSteps, ts)
	}

	return domain.TimelineResponse{
		WorkflowRunID: run.ID,
		Status:        string(run.Status),
		StartedAt:     run.StartedAt,
		FinishedAt:    run.FinishedAt,
		TotalMs:       elapsedMillis(run.StartedAt, run.FinishedAt, now),
		Steps:         timelineSteps,
	}
}

// sortStepRunsByStart orders the steps by when they started; those that have not
// come last, by ref.
func sortStepRunsByStart(stepRuns []domain.WorkflowStepRun) {
	sort.Slice(stepRuns, func(i, j int) bool {
		if stepRuns[i].StartedAt == nil && stepRuns[j].StartedAt == nil {
			return stepRuns[i].StepRef < stepRuns[j].StepRef
		}
		if stepRuns[i].StartedAt == nil {
			return false
		}
		if stepRuns[j].StartedAt == nil {
			return true
		}
		return stepRuns[i].StartedAt.Before(*stepRuns[j].StartedAt)
	})
}

// timelineWindows is the time each started step ran, up to now if it still does.
func timelineWindows(stepRuns []domain.WorkflowStepRun, now time.Time) []workflowTimelineWindow {
	windows := make([]workflowTimelineWindow, 0, len(stepRuns))
	for i := range stepRuns {
		sr := &stepRuns[i]
		if sr.StartedAt == nil {
			continue
		}
		end := now
		if sr.FinishedAt != nil {
			end = *sr.FinishedAt
		}
		windows = append(windows, workflowTimelineWindow{start: *sr.StartedAt, end: end, ref: sr.StepRef})
	}
	return windows
}

// elapsedMillis is how long something ran: zero before it starts, up to now
// before it finishes.
func elapsedMillis(startedAt, finishedAt *time.Time, now time.Time) int64 {
	switch {
	case startedAt == nil:
		return 0
	case finishedAt != nil:
		return finishedAt.Sub(*startedAt).Milliseconds()
	default:
		return now.Sub(*startedAt).Milliseconds()
	}
}

func buildWorkflowTimelineRelationships(windows []workflowTimelineWindow) (parallel map[string][]string, critical map[string]bool) {
	parallelMap := make(map[string][]string, len(windows))
	criticalRefs := make(map[string]bool, len(windows))
	if len(windows) == 0 {
		return parallelMap, criticalRefs
	}

	for _, w := range windows {
		criticalRefs[w.ref] = true
	}

	counts, totalParallelRefs := countWorkflowTimelineRelationships(windows, criticalRefs)
	if totalParallelRefs == 0 {
		return parallelMap, criticalRefs
	}

	storage := make([]string, totalParallelRefs)
	offset := 0
	for i, count := range counts {
		if count == 0 {
			continue
		}
		parallelMap[windows[i].ref] = storage[offset : offset : offset+count]
		offset += count
	}
	fillWorkflowTimelineRelationships(windows, parallelMap)
	return parallelMap, criticalRefs
}

// timelineActiveHint sizes the list of windows open at once.
const timelineActiveHint = 64

func countWorkflowTimelineRelationships(
	windows []workflowTimelineWindow,
	criticalRefs map[string]bool,
) (perWindow []int, total int) {
	var counts []int
	totalParallelRefs := 0
	countOverlap := func(windowIdx int) {
		if counts == nil {
			counts = make([]int, len(windows))
		}
		counts[windowIdx]++
		totalParallelRefs++
	}

	activeCap := min(len(windows), timelineActiveHint)
	active := make([]workflowTimelineWindow, 0, activeCap)
	for i, a := range windows {
		kept := active[:0]
		for _, prior := range active {
			if !prior.end.After(a.start) {
				continue
			}
			kept = append(kept, prior)
			countOverlap(i)
			dropShorterWindow(criticalRefs, a, prior)
		}
		active = kept

		for j := i + 1; j < len(windows) && windows[j].start.Before(a.end); j++ {
			next := windows[j]
			countOverlap(i)
			dropShorterWindow(criticalRefs, a, next)
		}
		active = append(active, a)
	}
	return counts, totalParallelRefs
}

// dropShorterWindow takes off the critical path whichever of two overlapping
// steps ends first.
func dropShorterWindow(criticalRefs map[string]bool, a, b workflowTimelineWindow) {
	if b.end.After(a.end) {
		criticalRefs[a.ref] = false
	}
	if a.end.After(b.end) {
		criticalRefs[b.ref] = false
	}
}

func fillWorkflowTimelineRelationships(windows []workflowTimelineWindow, parallelMap map[string][]string) {
	activeCap := min(len(windows), timelineActiveHint)
	active := make([]workflowTimelineWindow, 0, activeCap)
	for i, a := range windows {
		kept := active[:0]
		for _, prior := range active {
			if !prior.end.After(a.start) {
				continue
			}
			kept = append(kept, prior)
			parallelMap[a.ref] = append(parallelMap[a.ref], prior.ref)
		}
		active = kept

		for j := i + 1; j < len(windows) && windows[j].start.Before(a.end); j++ {
			parallelMap[a.ref] = append(parallelMap[a.ref], windows[j].ref)
		}
		active = append(active, a)
	}
}

type workflowTimelineWaitTracker struct {
	finishedAt        []time.Time
	finishIdx         int
	mostRecentFinish  time.Time
	hasFinishedBefore bool
}

func newWorkflowTimelineWaitTracker(stepRuns []domain.WorkflowStepRun) workflowTimelineWaitTracker {
	finishedAt := make([]time.Time, 0, len(stepRuns))
	for i := range stepRuns {
		sr := &stepRuns[i]
		if sr.FinishedAt != nil {
			finishedAt = append(finishedAt, *sr.FinishedAt)
		}
	}
	sort.Slice(finishedAt, func(i, j int) bool {
		return finishedAt[i].Before(finishedAt[j])
	})
	return workflowTimelineWaitTracker{finishedAt: finishedAt}
}

func (t *workflowTimelineWaitTracker) waitBefore(startedAt *time.Time) int64 {
	if startedAt == nil {
		return 0
	}
	for t.finishIdx < len(t.finishedAt) && !t.finishedAt[t.finishIdx].After(*startedAt) {
		t.mostRecentFinish = t.finishedAt[t.finishIdx]
		t.hasFinishedBefore = true
		t.finishIdx++
	}
	if !t.hasFinishedBefore {
		return 0
	}
	if gap := startedAt.Sub(t.mostRecentFinish).Milliseconds(); gap > 0 {
		return gap
	}
	return 0
}
