package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestHandleGetPipelineRunTimeline_Success_PIPE140(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()
	start := now.Add(-10 * time.Second)
	mid := now.Add(-5 * time.Second)
	end := now.Add(-1 * time.Second)

	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{
				ID:         "wr-1",
				ProjectID:  "proj-1",
				Status:     domain.WfStatusCompleted,
				StartedAt:  &start,
				FinishedAt: &end,
			}, nil
		},
		ListStepRunsByPipelineRunFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{
					ID:         "sr-1",
					StepRef:    "step-a",
					Status:     domain.StepCompleted,
					StartedAt:  &start,
					FinishedAt: &mid,
				},
				{
					ID:         "sr-2",
					StepRef:    "step-b",
					Status:     domain.StepCompleted,
					StartedAt:  &mid,
					FinishedAt: &end,
				},
			}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/wr-1/timeline", ""))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var resp domain.TimelineResponse
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&resp))
	require.Equal(t, "wr-1", resp.
		PipelineRunID,
	)
	require.Equal(t, "completed",
		resp.Status,
	)
	require.Len(t,
		resp.Steps, 2)
	require.Equal(t, "step-a", resp.
		Steps[0].StepRef)
	require.Positive(t, resp.Steps[0].
		DurationMs)
	require.Positive(t, resp.TotalMs)
}

func TestHandleGetPipelineRunTimeline_ParallelDetection(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()
	start := now.Add(-10 * time.Second)
	mid := now.Add(-5 * time.Second)
	end := now.Add(-1 * time.Second)

	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{
				ID:         "wr-1",
				ProjectID:  "proj-1",
				Status:     domain.WfStatusCompleted,
				StartedAt:  &start,
				FinishedAt: &end,
			}, nil
		},
		ListStepRunsByPipelineRunFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			// Two overlapping steps (parallel).
			return []domain.PipelineStepRun{
				{
					ID:         "sr-1",
					StepRef:    "step-a",
					Status:     domain.StepCompleted,
					StartedAt:  &start,
					FinishedAt: &mid,
				},
				{
					ID:         "sr-2",
					StepRef:    "step-b",
					Status:     domain.StepCompleted,
					StartedAt:  &start,
					FinishedAt: &end,
				},
			}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/wr-1/timeline", ""))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var resp domain.TimelineResponse
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&resp))
	require.False(t, len(resp.Steps[0].ParallelWith) !=
		1 || resp.Steps[0].
		ParallelWith[0] !=
		"step-b",
	)
	require.False(t, len(resp.Steps[1].ParallelWith) !=
		1 || resp.Steps[1].
		ParallelWith[0] !=
		"step-a",
	)

	// Both steps should be parallel with each other.
}

func TestHandleGetPipelineRunTimeline_NotFound(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return nil, store.ErrPipelineRunNotFound
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/wr-missing/timeline", ""))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

func TestHandleGetPipelineRunTimeline_EmptySteps(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()

	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{
				ID:        "wr-1",
				ProjectID: "proj-1",
				Status:    domain.WfStatusRunning,
				StartedAt: &now,
			}, nil
		},
		ListStepRunsByPipelineRunFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{}, nil
		},
	}

	srv := newPipelineTestServer(t, ms, &mockQueue{}, nil, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/pipeline-runs/wr-1/timeline", ""))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var resp domain.TimelineResponse
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&resp))
	require.Empty(t,
		resp.Steps)
}

func TestBuildPipelineRunTimeline_WaitUsesMostRecentFinishedStepBeforeStart(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	run := &domain.PipelineRun{ID: "wr-1", Status: domain.WfStatusRunning, StartedAt: &base}
	longStart := base
	longEnd := base.Add(100 * time.Second)
	shortStart := base.Add(10 * time.Second)
	shortEnd := base.Add(20 * time.Second)
	waitingStart := base.Add(50 * time.Second)
	waitingEnd := base.Add(60 * time.Second)

	resp := buildPipelineRunTimeline(run, []domain.PipelineStepRun{
		{ID: "sr-long", StepRef: "long", Status: domain.StepCompleted, StartedAt: &longStart, FinishedAt: &longEnd},
		{ID: "sr-short", StepRef: "short", Status: domain.StepCompleted, StartedAt: &shortStart, FinishedAt: &shortEnd},
		{ID: "sr-waiting", StepRef: "waiting", Status: domain.StepCompleted, StartedAt: &waitingStart, FinishedAt: &waitingEnd},
	}, base.Add(2*time.Minute))

	step := timelineStepByRef(t, resp.Steps, "waiting")
	require.Equal(t, int64(30*time.
		Second/
		time.Millisecond,
	), step.WaitMs,
	)
}

func TestBuildPipelineRunTimeline_CriticalRefsDenseOverlap(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	run := &domain.PipelineRun{ID: "wr-1", Status: domain.WfStatusRunning, StartedAt: &base}
	start := base
	endA := base.Add(10 * time.Second)
	endB := base.Add(20 * time.Second)
	endC := base.Add(30 * time.Second)

	resp := buildPipelineRunTimeline(run, []domain.PipelineStepRun{
		{ID: "sr-a", StepRef: "a", Status: domain.StepCompleted, StartedAt: &start, FinishedAt: &endA},
		{ID: "sr-b", StepRef: "b", Status: domain.StepCompleted, StartedAt: &start, FinishedAt: &endB},
		{ID: "sr-c", StepRef: "c", Status: domain.StepCompleted, StartedAt: &start, FinishedAt: &endC},
	}, base.Add(time.Minute))
	require.False(t, timelineStepByRef(t,
		resp.Steps,
		"a").OnCriticalPath)
	require.False(t, timelineStepByRef(t,
		resp.Steps,
		"b").OnCriticalPath)
	require.True(
		t, timelineStepByRef(t,
			resp.Steps,
			"c").OnCriticalPath)
}

func TestBuildPipelineTimelineRelationships_NoBoundaryOverlap(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	windows := []pipelineTimelineWindow{
		{ref: "a", start: base, end: base.Add(time.Second)},
		{ref: "b", start: base.Add(time.Second), end: base.Add(2 * time.Second)},
		{ref: "c", start: base.Add(2 * time.Second), end: base.Add(3 * time.Second)},
	}

	parallelMap, criticalRefs := buildPipelineTimelineRelationships(windows)

	for _, ref := range []string{"a", "b", "c"} {
		require.Empty(t,
			parallelMap[ref])
		require.True(
			t, criticalRefs[ref])
	}
}

func TestBuildPipelineTimelineRelationships_NestedOverlapOrdering(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	windows := []pipelineTimelineWindow{
		{ref: "outer", start: base, end: base.Add(10 * time.Second)},
		{ref: "inner-a", start: base.Add(time.Second), end: base.Add(2 * time.Second)},
		{ref: "inner-b", start: base.Add(3 * time.Second), end: base.Add(4 * time.Second)},
		{ref: "tail", start: base.Add(10 * time.Second), end: base.Add(11 * time.Second)},
	}

	parallelMap, criticalRefs := buildPipelineTimelineRelationships(windows)
	require.True(
		t, slices.Equal(parallelMap["outer"],
			[]string{
				"inner-a",
				"inner-b",
			}))
	require.True(
		t, slices.Equal(parallelMap["inner-a"], []string{"outer"}))
	require.True(
		t, slices.Equal(parallelMap["inner-b"], []string{"outer"}))
	require.Empty(t,
		parallelMap["tail"],
	)
	require.False(t, !criticalRefs["outer"] || criticalRefs["inner-a"] ||
		criticalRefs["inner-b"] ||
		!criticalRefs["tail"])
}

func TestBuildPipelineTimelineRelationships_DenseEquivalence(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	staggered := make([]pipelineTimelineWindow, 48)
	for i := range staggered {
		start := base.Add(time.Duration(i*3) * time.Second)
		end := start.Add(time.Duration(1+(i*7)%25) * time.Second)
		staggered[i] = pipelineTimelineWindow{
			ref:   fmt.Sprintf("staggered-%02d", i),
			start: start,
			end:   end,
		}
	}
	tests := []struct {
		name    string
		windows []pipelineTimelineWindow
	}{
		{name: "dense 32", windows: denseTimelineWindows(base, 32)},
		{name: "dense 96", windows: denseTimelineWindows(base, 96)},
		{name: "staggered", windows: staggered},
		{
			name: "boundaries and zero duration",
			windows: []pipelineTimelineWindow{
				{ref: "a", start: base, end: base.Add(10 * time.Second)},
				{ref: "b", start: base.Add(5 * time.Second), end: base.Add(5 * time.Second)},
				{ref: "c", start: base.Add(10 * time.Second), end: base.Add(12 * time.Second)},
				{ref: "d", start: base.Add(10 * time.Second), end: base.Add(20 * time.Second)},
				{ref: "e", start: base.Add(20 * time.Second), end: base.Add(20 * time.Second)},
			},
		},
		{
			name: "unsorted windows",
			windows: []pipelineTimelineWindow{
				{ref: "late", start: base.Add(5 * time.Second), end: base.Add(10 * time.Second)},
				{ref: "early", start: base, end: base.Add(6 * time.Second)},
				{ref: "wide", start: base.Add(2 * time.Second), end: base.Add(20 * time.Second)},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			gotParallel, gotCritical := buildPipelineTimelineRelationships(tt.windows)
			wantParallel, wantCritical := referencePipelineTimelineRelationships(tt.windows)
			require.Equal(t, wantParallel, gotParallel)
			require.Equal(t, wantCritical, gotCritical)
		})
	}
}

func denseTimelineWindows(base time.Time, size int) []pipelineTimelineWindow {
	windows := make([]pipelineTimelineWindow, size)
	for i := range windows {
		windows[i] = pipelineTimelineWindow{
			ref:   fmt.Sprintf("step-%02d", i),
			start: base.Add(time.Duration(i) * time.Millisecond),
			end:   base.Add(time.Hour),
		}
	}
	return windows
}

// referencePipelineTimelineRelationships is the pairwise form the indexed
// sweep in buildPipelineTimelineRelationships must reproduce exactly.
//
//nolint:gocritic // unnamed results are clear from the signature
func referencePipelineTimelineRelationships(windows []pipelineTimelineWindow) (map[string][]string, map[string]bool) {
	parallelMap := make(map[string][]string, len(windows))
	criticalRefs := make(map[string]bool, len(windows))
	if len(windows) == 0 {
		return parallelMap, criticalRefs
	}
	for _, window := range windows {
		criticalRefs[window.ref] = true
	}
	counts := make([]int, len(windows))
	total := 0
	drop := func(a, b pipelineTimelineWindow) {
		if b.end.After(a.end) {
			criticalRefs[a.ref] = false
		}
		if a.end.After(b.end) {
			criticalRefs[b.ref] = false
		}
	}
	active := make([]pipelineTimelineWindow, 0, min(len(windows), timelineActiveHint))
	for i, a := range windows {
		kept := active[:0]
		for _, prior := range active {
			if !prior.end.After(a.start) {
				continue
			}
			kept = append(kept, prior)
			counts[i]++
			total++
			drop(a, prior)
		}
		active = kept
		for j := i + 1; j < len(windows) && windows[j].start.Before(a.end); j++ {
			next := windows[j]
			counts[i]++
			total++
			drop(a, next)
		}
		active = append(active, a)
	}
	if total == 0 {
		return parallelMap, criticalRefs
	}
	storage := make([]string, total)
	offset := 0
	for i, count := range counts {
		if count == 0 {
			continue
		}
		parallelMap[windows[i].ref] = storage[offset : offset : offset+count]
		offset += count
	}
	active = active[:0]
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
	return parallelMap, criticalRefs
}

func TestEstimatePipelineCriticalPath_DeterministicWideReadyQueue(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	steps := []domain.PipelineStep{
		{StepRef: "root-c", StepType: domain.PipelineStepTypeJob, TimeoutSecsOverride: 1},
		{StepRef: "root-a", StepType: domain.PipelineStepTypeJob, TimeoutSecsOverride: 1},
		{StepRef: "root-b", StepType: domain.PipelineStepTypeJob, TimeoutSecsOverride: 1},
		{StepRef: "join", StepType: domain.PipelineStepTypeJob, DependsOn: []string{"root-b", "root-a", "root-c"}, TimeoutSecsOverride: 5},
	}

	path, estimateMS, remainingMS := estimatePipelineCriticalPath(steps, nil, now)
	require.True(
		t, slices.Equal(path,
			[]string{
				"root-b",
				"join",
			}))
	require.EqualValues(t, 6_000, estimateMS)
	require.EqualValues(t, 6_000, remainingMS)
}

func TestEstimatePipelineCriticalPath_IgnoresUnknownDependencies(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	steps := []domain.PipelineStep{
		{StepRef: "a", StepType: domain.PipelineStepTypeJob, DependsOn: []string{"external"}, TimeoutSecsOverride: 2},
		{StepRef: "b", StepType: domain.PipelineStepTypeJob, DependsOn: []string{"a"}, TimeoutSecsOverride: 3},
	}

	path, estimateMS, remainingMS := estimatePipelineCriticalPath(steps, nil, now)
	require.True(
		t, slices.Equal(path,
			[]string{
				"a",
				"b",
			}))
	require.EqualValues(t, 5_000, estimateMS)
	require.EqualValues(t, 5_000, remainingMS)
}

func TestEstimateStepTiming_RunningPastTimeoutClampsRemaining(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	startedAt := now.Add(-3 * time.Second)

	estimateMS, remainingMS := estimateStepTiming(
		&domain.PipelineStep{StepRef: "slow", StepType: domain.PipelineStepTypeJob, TimeoutSecsOverride: 2},
		domain.PipelineStepRun{StepRef: "slow", Status: domain.StepRunning, StartedAt: &startedAt},
		now,
	)
	require.EqualValues(t, 2_000, estimateMS)
	require.EqualValues(t, 0, remainingMS)
}

func timelineStepByRef(t *testing.T, steps []domain.TimelineStep, ref string) domain.TimelineStep {
	t.Helper()
	for _, step := range steps {
		if step.StepRef == ref {
			return step
		}
	}
	require.Failf(t, "test failure",

		"step %q not found", ref)
	return domain.TimelineStep{}
}

var (
	timelineResponseSink      domain.TimelineResponse
	criticalPathSink          []string
	criticalPathEstimateSink  int64
	criticalPathRemainingSink int64
)

func BenchmarkEstimatePipelineCriticalPath_WideReadyQueue(b *testing.B) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

	for _, size := range []int{128, 512} {
		b.Run(fmt.Sprintf("roots=%d", size), func(b *testing.B) {
			steps := make([]domain.PipelineStep, 0, size+1)
			deps := make([]string, 0, size)
			for i := range size {
				ref := fmt.Sprintf("root-%04d", i)
				steps = append(steps, domain.PipelineStep{
					StepRef:             ref,
					StepType:            domain.PipelineStepTypeJob,
					TimeoutSecsOverride: 1,
				})
				deps = append(deps, ref)
			}
			steps = append(steps, domain.PipelineStep{
				StepRef:             "join",
				StepType:            domain.PipelineStepTypeJob,
				DependsOn:           deps,
				TimeoutSecsOverride: 10,
			})

			b.ReportAllocs()
			for b.Loop() {
				criticalPathSink, criticalPathEstimateSink, criticalPathRemainingSink = estimatePipelineCriticalPath(steps, nil, now)
			}
		})
	}
}

func BenchmarkBuildPipelineRunTimeline_DenseOverlap(b *testing.B) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	start := now.Add(-time.Hour)
	end := now.Add(time.Hour)
	run := &domain.PipelineRun{
		ID:         "wr-bench",
		Status:     domain.WfStatusRunning,
		StartedAt:  &start,
		FinishedAt: &end,
	}
	buildTimeline := buildPipelineRunTimeline
	if os.Getenv("STRAIT_TIMELINE_BENCH_OLD") == "1" {
		buildTimeline = buildPipelineRunTimelineOldForBenchmark
	}

	for _, size := range []int{32, 96} {
		b.Run(fmt.Sprintf("steps=%d", size), func(b *testing.B) {
			stepRuns := make([]domain.PipelineStepRun, size)
			for i := range stepRuns {
				stepStart := start.Add(time.Duration(i) * time.Millisecond)
				stepRuns[i] = domain.PipelineStepRun{
					ID:         fmt.Sprintf("sr-%d", i),
					StepRef:    fmt.Sprintf("step-%d", i),
					Status:     domain.StepCompleted,
					StartedAt:  &stepStart,
					FinishedAt: &end,
				}
			}

			b.ReportAllocs()
			for b.Loop() {
				timelineResponseSink = buildTimeline(run, stepRuns, now)
			}
		})
	}
}

func BenchmarkBuildPipelineRunTimeline_SparseNoOverlap(b *testing.B) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	start := now.Add(-time.Hour)
	end := start.Add(time.Second)
	run := &domain.PipelineRun{
		ID:         "wr-sparse-bench",
		Status:     domain.WfStatusCompleted,
		StartedAt:  &start,
		FinishedAt: &end,
	}

	for _, size := range []int{256, 1024} {
		b.Run(fmt.Sprintf("steps=%d", size), func(b *testing.B) {
			stepRuns := make([]domain.PipelineStepRun, size)
			for i := range stepRuns {
				stepStart := start.Add(time.Duration(i*2) * time.Second)
				stepEnd := stepStart.Add(time.Second)
				stepRuns[i] = domain.PipelineStepRun{
					ID:         fmt.Sprintf("sr-%d", i),
					StepRef:    fmt.Sprintf("step-%d", i),
					Status:     domain.StepCompleted,
					StartedAt:  &stepStart,
					FinishedAt: &stepEnd,
				}
			}

			b.ReportAllocs()
			for b.Loop() {
				timelineResponseSink = buildPipelineRunTimeline(run, stepRuns, now)
			}
		})
	}
}

func buildPipelineRunTimelineOldForBenchmark(run *domain.PipelineRun, stepRuns []domain.PipelineStepRun, now time.Time) domain.TimelineResponse {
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

	parallelMap := buildPipelineTimelineParallelMap(windows)
	criticalRefs := make(map[string]bool)
	for _, w := range windows {
		isOnCritical := true
		for _, pRef := range parallelMap[w.ref] {
			for _, w2 := range windows {
				if w2.ref == pRef && w2.end.After(w.end) {
					isOnCritical = false
					break
				}
			}
			if !isOnCritical {
				break
			}
		}
		if isOnCritical {
			criticalRefs[w.ref] = true
		}
	}

	timelineSteps := make([]domain.TimelineStep, 0, len(stepRuns))
	for i := range stepRuns {
		sr := &stepRuns[i]
		var durationMs int64
		if sr.StartedAt != nil {
			if sr.FinishedAt != nil {
				durationMs = sr.FinishedAt.Sub(*sr.StartedAt).Milliseconds()
			} else {
				durationMs = now.Sub(*sr.StartedAt).Milliseconds()
			}
		}

		var waitMs int64
		if sr.StartedAt != nil && i > 0 {
			for k := i - 1; k >= 0; k-- {
				if stepRuns[k].FinishedAt != nil {
					gap := sr.StartedAt.Sub(*stepRuns[k].FinishedAt).Milliseconds()
					if gap > 0 {
						waitMs = gap
					}
					break
				}
			}
		}

		timelineSteps = append(timelineSteps, domain.TimelineStep{
			StepRunID:      sr.ID,
			StepRef:        sr.StepRef,
			Status:         string(sr.Status),
			StartedAt:      sr.StartedAt,
			FinishedAt:     sr.FinishedAt,
			DurationMs:     durationMs,
			ParallelWith:   parallelMap[sr.StepRef],
			OnCriticalPath: criticalRefs[sr.StepRef],
			WaitMs:         waitMs,
		})
	}

	var totalMs int64
	if run.StartedAt != nil {
		if run.FinishedAt != nil {
			totalMs = run.FinishedAt.Sub(*run.StartedAt).Milliseconds()
		} else {
			totalMs = now.Sub(*run.StartedAt).Milliseconds()
		}
	}

	return domain.TimelineResponse{
		PipelineRunID: run.ID,
		Status:        string(run.Status),
		StartedAt:     run.StartedAt,
		FinishedAt:    run.FinishedAt,
		TotalMs:       totalMs,
		Steps:         timelineSteps,
	}
}

// buildPipelineTimelineParallelMap compares every pair of windows: the plain
// form the sweep of buildPipelineTimelineRelationships is measured against.
func buildPipelineTimelineParallelMap(windows []pipelineTimelineWindow) map[string][]string {
	parallelMap := make(map[string][]string, len(windows))
	for i, a := range windows {
		for j, b := range windows {
			if i == j {
				continue
			}
			// Two windows overlap if a.start < b.end AND b.start < a.end.
			if a.start.Before(b.end) && b.start.Before(a.end) {
				parallelMap[a.ref] = append(parallelMap[a.ref], b.ref)
			}
		}
	}
	return parallelMap
}
