package api

import (
	"slices"
	"sort"
	"time"

	"strait/internal/domain"
)

type pipelineTimelineWindow struct {
	start time.Time
	end   time.Time
	ref   string
}

func buildPipelineRunTimeline(run *domain.PipelineRun, stepRuns []domain.PipelineStepRun, now time.Time) domain.TimelineResponse {
	sortStepRunsByStart(stepRuns)

	windows := timelineWindows(stepRuns, now)
	parallelMap, criticalRefs := buildPipelineTimelineRelationships(windows)
	waitTracker := newPipelineTimelineWaitTracker(stepRuns)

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
		PipelineRunID: run.ID,
		Status:        string(run.Status),
		StartedAt:     run.StartedAt,
		FinishedAt:    run.FinishedAt,
		TotalMs:       elapsedMillis(run.StartedAt, run.FinishedAt, now),
		Steps:         timelineSteps,
	}
}

// sortStepRunsByStart orders the steps by when they started; those that have not
// come last, by ref.
func sortStepRunsByStart(stepRuns []domain.PipelineStepRun) {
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
func timelineWindows(stepRuns []domain.PipelineStepRun, now time.Time) []pipelineTimelineWindow {
	windows := make([]pipelineTimelineWindow, 0, len(stepRuns))
	for i := range stepRuns {
		sr := &stepRuns[i]
		if sr.StartedAt == nil {
			continue
		}
		end := now
		if sr.FinishedAt != nil {
			end = *sr.FinishedAt
		}
		windows = append(windows, pipelineTimelineWindow{start: *sr.StartedAt, end: end, ref: sr.StepRef})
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

func buildPipelineTimelineRelationships(windows []pipelineTimelineWindow) (parallel map[string][]string, critical map[string]bool) {
	parallelMap := make(map[string][]string, len(windows))
	criticalRefs := make(map[string]bool, len(windows))
	if len(windows) == 0 {
		return parallelMap, criticalRefs
	}

	counts, criticalByWindow, totalParallelRefs := countPipelineTimelineRelationships(windows)
	for i := range windows {
		criticalRefs[windows[i].ref] = true
	}
	for i, onCritical := range criticalByWindow {
		if !onCritical {
			criticalRefs[windows[i].ref] = false
		}
	}
	if totalParallelRefs == 0 {
		return parallelMap, criticalRefs
	}

	storage := make([]string, totalParallelRefs)
	offset := 0
	for i, count := range counts {
		if count == 0 {
			counts[i] = -1
			continue
		}
		parallelMap[windows[i].ref] = storage[offset : offset+count]
		counts[i] = offset
		offset += count
	}
	fillPipelineTimelineRelationships(windows, counts, storage)
	return parallelMap, criticalRefs
}

// timelineActiveHint sizes the list of windows open at once.
const timelineActiveHint = 64

func countPipelineTimelineRelationships(
	windows []pipelineTimelineWindow,
) (perWindow []int, criticalByWindow []bool, total int) {
	n := len(windows)
	counts := make([]int, n)
	critical := make([]bool, n)
	for i := range critical {
		critical[i] = true
	}
	sorted := timelineWindowsSortedByStart(windows)
	activeCap := min(n, timelineActiveHint)
	active := make([]int, 0, activeCap)
	for i := range windows {
		a := &windows[i]
		kept := active[:0]
		for _, priorIdx := range active {
			if !windows[priorIdx].end.After(a.start) {
				continue
			}
			kept = append(kept, priorIdx)
			counts[i]++
			dropShorterIndexedWindow(critical, windows, i, priorIdx)
		}
		active = kept
		if sorted {
			counts[i] += timelineFutureOverlapCount(windows, i)
		} else {
			for j := i + 1; j < n && windows[j].start.Before(a.end); j++ {
				counts[i]++
				dropShorterIndexedWindow(critical, windows, i, j)
			}
		}
		total += counts[i]
		active = append(active, i)
	}
	return counts, critical, total
}

func timelineWindowsSortedByStart(windows []pipelineTimelineWindow) bool {
	for i := 1; i < len(windows); i++ {
		if windows[i].start.Before(windows[i-1].start) {
			return false
		}
	}
	return true
}

func timelineFutureOverlapCount(windows []pipelineTimelineWindow, i int) int {
	rest := windows[i+1:]
	return sort.Search(len(rest), func(j int) bool {
		return !rest[j].start.Before(windows[i].end)
	})
}

// dropShorterIndexedWindow takes off the critical path whichever of two
// overlapping steps ends first.
func dropShorterIndexedWindow(critical []bool, windows []pipelineTimelineWindow, a, b int) {
	if windows[b].end.After(windows[a].end) {
		critical[a] = false
	} else if windows[a].end.After(windows[b].end) {
		critical[b] = false
	}
}

// fillPipelineTimelineRelationships writes each window's parallel refs straight
// into the shared storage. cursors holds each window's write offset, or -1 when
// it has no parallel refs.
func fillPipelineTimelineRelationships(windows []pipelineTimelineWindow, cursors []int, storage []string) {
	n := len(windows)
	activeCap := min(n, timelineActiveHint)
	active := make([]int, 0, activeCap)
	for i := range windows {
		a := &windows[i]
		cursor := cursors[i]
		kept := active[:0]
		for _, priorIdx := range active {
			if !windows[priorIdx].end.After(a.start) {
				continue
			}
			kept = append(kept, priorIdx)
			if cursor >= 0 {
				storage[cursor] = windows[priorIdx].ref
				cursor++
			}
		}
		active = kept
		if cursor >= 0 {
			for j := i + 1; j < n && windows[j].start.Before(a.end); j++ {
				storage[cursor] = windows[j].ref
				cursor++
			}
		}
		active = append(active, i)
	}
}

type pipelineTimelineWaitTracker struct {
	finishedAt        []time.Time
	finishIdx         int
	mostRecentFinish  time.Time
	hasFinishedBefore bool
}

func newPipelineTimelineWaitTracker(stepRuns []domain.PipelineStepRun) pipelineTimelineWaitTracker {
	finishedAt := make([]time.Time, 0, len(stepRuns))
	for i := range stepRuns {
		sr := &stepRuns[i]
		if sr.FinishedAt != nil {
			finishedAt = append(finishedAt, *sr.FinishedAt)
		}
	}
	if len(finishedAt) > 1 {
		slices.SortFunc(finishedAt, time.Time.Compare)
	}
	return pipelineTimelineWaitTracker{finishedAt: finishedAt}
}

func (t *pipelineTimelineWaitTracker) waitBefore(startedAt *time.Time) int64 {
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
