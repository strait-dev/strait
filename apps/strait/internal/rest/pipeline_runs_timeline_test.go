package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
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
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/wr-1/timeline", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var resp RunTimeline
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&resp))
	require.Equal(t, "wr-1", resp.RunID)
	require.Equal(t, domain.RunStateCompleted, resp.Status)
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
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/wr-1/timeline", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var resp RunTimeline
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
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/wr-missing/timeline", "", "proj-1"))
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
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/wr-1/timeline", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var resp RunTimeline
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&resp))
	require.Empty(t,
		resp.Steps)
}

func TestBuildPipelineRunTimeline_WaitUsesMostRecentFinishedStepBeforeStart(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	longStart := base
	longEnd := base.Add(100 * time.Second)
	shortStart := base.Add(10 * time.Second)
	shortEnd := base.Add(20 * time.Second)
	waitingStart := base.Add(50 * time.Second)
	waitingEnd := base.Add(60 * time.Second)

	steps := pipelineTimelineSteps([]domain.PipelineStepRun{
		{ID: "sr-long", StepRef: "long", Status: domain.StepCompleted, StartedAt: &longStart, FinishedAt: &longEnd},
		{ID: "sr-short", StepRef: "short", Status: domain.StepCompleted, StartedAt: &shortStart, FinishedAt: &shortEnd},
		{ID: "sr-waiting", StepRef: "waiting", Status: domain.StepCompleted, StartedAt: &waitingStart, FinishedAt: &waitingEnd},
	}, base.Add(2*time.Minute))

	step := timelineStepByRef(t, steps, "waiting")
	require.Equal(t, int64(30*time.
		Second/
		time.Millisecond,
	), step.WaitMs,
	)
}

func TestBuildPipelineRunTimeline_CriticalRefsDenseOverlap(t *testing.T) {
	t.Parallel()
	base := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	start := base
	endA := base.Add(10 * time.Second)
	endB := base.Add(20 * time.Second)
	endC := base.Add(30 * time.Second)

	steps := pipelineTimelineSteps([]domain.PipelineStepRun{
		{ID: "sr-a", StepRef: "a", Status: domain.StepCompleted, StartedAt: &start, FinishedAt: &endA},
		{ID: "sr-b", StepRef: "b", Status: domain.StepCompleted, StartedAt: &start, FinishedAt: &endB},
		{ID: "sr-c", StepRef: "c", Status: domain.StepCompleted, StartedAt: &start, FinishedAt: &endC},
	}, base.Add(time.Minute))
	require.False(t, timelineStepByRef(t, steps,
		"a").OnCriticalPath)
	require.False(t, timelineStepByRef(t, steps,
		"b").OnCriticalPath)
	require.True(
		t, timelineStepByRef(t, steps,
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
	timelineStepsSink         []domain.TimelineStep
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

func BenchmarkBuildPipelineRunTimeline_SparseNoOverlap(b *testing.B) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	start := now.Add(-time.Hour)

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
				timelineStepsSink = pipelineTimelineSteps(stepRuns, now)
			}
		})
	}
}
