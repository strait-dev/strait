//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package pipelines

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func newTestCallback(ms *mockCallbackStore) *StepCallback {
	return NewStepCallback(ms, NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()), slog.Default())
}

// testWfCtx builds a wfCtx from inline data for tests that call internal methods directly.
func testWfCtx(run *domain.PipelineRun, steps []domain.PipelineStep) *wfCtx {
	stepByRef := make(map[string]domain.PipelineStep, len(steps))
	stepIndex := make(map[string]int, len(steps))
	for i := range steps {
		st := &steps[i]
		stepByRef[st.StepRef] = *st
		stepIndex[st.StepRef] = i
	}
	return &wfCtx{run: run, steps: steps, stepByRef: stepByRef, stepIndex: stepIndex}
}

func TestHandleFailedStep_SkipDependentsPolicy_PIPE084(t *testing.T) {
	t.Parallel()
	skippedIDs := make(map[string]bool)
	ms := &mockCallbackStore{
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "a", OnFailure: domain.SkipDependents},
				{StepRef: "b", DependsOn: []string{"a"}},
				{StepRef: "c"},
			}, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-a", StepRef: "a", Status: domain.StepFailed},
				{ID: "sr-b", StepRef: "b", Status: domain.StepWaiting},
				{ID: "sr-c", StepRef: "c", Status: domain.StepCompleted},
			}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
			if status == domain.StepSkipped {
				skippedIDs[id] = true
			}
			return nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
	}

	cb := newTestCallback(ms)
	stepRun := &domain.PipelineStepRun{ID: "sr-a", PipelineRunID: "wr-1", StepRef: "a", Status: domain.StepFailed}
	wc := testWfCtx(
		&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning},
		[]domain.PipelineStep{
			{StepRef: "a", OnFailure: domain.SkipDependents},
			{StepRef: "b", DependsOn: []string{"a"}},
			{StepRef: "c"},
		},
	)
	require.NoError(t,
		cb.handleFailedStep(context.
			Background(), stepRun,
			wc))
	require.True(t, skippedIDs["sr-b"])
	require.False(t, skippedIDs["sr-c"])
}

func TestHandleFailedStep_ContinuePolicy(t *testing.T) {
	t.Parallel()
	pipelineChecked := false
	ms := &mockCallbackStore{
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "a", OnFailure: domain.Continue},
			}, nil
		},
		incrementStepDepsFn: func(_ context.Context, _, _ string) ([]depResult, error) {
			return nil, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			pipelineChecked = true
			return []domain.PipelineStepRun{
				{ID: "sr-a", StepRef: "a", Status: domain.StepFailed},
			}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			return nil
		},
	}

	cb := newTestCallback(ms)
	stepRun := &domain.PipelineStepRun{ID: "sr-a", PipelineRunID: "wr-1", StepRef: "a", Status: domain.StepFailed}
	wc := testWfCtx(
		&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning},
		[]domain.PipelineStep{
			{StepRef: "a", OnFailure: domain.Continue},
		},
	)
	require.NoError(t,
		cb.handleFailedStep(context.
			Background(), stepRun,
			wc))
	require.True(t, pipelineChecked)
}

func TestHandleFailedStep_DefaultPolicy(t *testing.T) {
	t.Parallel()
	pipelineFailed := false
	ms := &mockCallbackStore{
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "a"}, // No OnFailure set → defaults to fail_pipeline.
			}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, to domain.PipelineRunStatus, _ map[string]any) error {
			if to == domain.WfStatusFailed {
				pipelineFailed = true
			}
			return nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return nil, nil
		},
	}

	cb := newTestCallback(ms)
	stepRun := &domain.PipelineStepRun{ID: "sr-a", PipelineRunID: "wr-1", StepRef: "a", Status: domain.StepFailed, Error: "boom"}
	wc := testWfCtx(
		&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning},
		[]domain.PipelineStep{
			{StepRef: "a"},
		},
	)
	require.NoError(t,
		cb.handleFailedStep(context.
			Background(), stepRun,
			wc))
	require.True(t, pipelineFailed)
}

func TestCancelRemainingSteps_PIPE091(t *testing.T) {
	t.Parallel()
	canceledIDs := make(map[string]bool)
	ms := &mockCallbackStore{
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-1", StepRef: "s1", Status: domain.StepCompleted},
				{ID: "sr-2", StepRef: "s2", Status: domain.StepWaiting},
				{ID: "sr-3", StepRef: "s3", Status: domain.StepPending},
				{ID: "sr-4", StepRef: "s4", Status: domain.StepFailed},
			}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
			if status == domain.StepCanceled {
				canceledIDs[id] = true
			}
			return nil
		},
	}

	cb := newTestCallback(ms)
	require.NoError(t,
		cb.cancelRemainingSteps(context.
			Background(),
			"p-1", "wr-1"))
	require.False(t, !canceledIDs["sr-2"] || !canceledIDs["sr-3"])
	require.False(t, canceledIDs["sr-1"] || canceledIDs["sr-4"])
}

func TestCheckPipelineCompletion_AllCompleted(t *testing.T) {
	t.Parallel()
	wfStatus := domain.WfStatusRunning
	ms := &mockCallbackStore{
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-1", StepRef: "s1", Status: domain.StepCompleted},
				{ID: "sr-2", StepRef: "s2", Status: domain.StepCompleted},
			}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "s1"},
				{StepRef: "s2"},
			}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, to domain.PipelineRunStatus, _ map[string]any) error {
			wfStatus = to
			return nil
		},
	}

	cb := newTestCallback(ms)
	wc := testWfCtx(
		&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning},
		[]domain.PipelineStep{{StepRef: "s1"}, {StepRef: "s2"}},
	)
	require.NoError(t,
		cb.checkPipelineCompletion(context.
			Background(), "wr-1",
			wc))
	require.Equal(t, domain.
		WfStatusCompleted,
		wfStatus,
	)
}

func TestCheckPipelineCompletion_HasNonTerminal(t *testing.T) {
	t.Parallel()
	wfUpdated := false
	ms := &mockCallbackStore{
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-1", StepRef: "s1", Status: domain.StepCompleted},
				{ID: "sr-2", StepRef: "s2", Status: domain.StepRunning},
			}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, _ domain.PipelineRunStatus, _ map[string]any) error {
			wfUpdated = true
			return nil
		},
	}

	cb := newTestCallback(ms)
	wc := testWfCtx(
		&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning},
		[]domain.PipelineStep{{StepRef: "s1"}, {StepRef: "s2"}},
	)
	require.NoError(t,
		cb.checkPipelineCompletion(context.
			Background(), "wr-1",
			wc))
	require.False(t, wfUpdated)
}

func TestCheckPipelineCompletion_FailedWithContinuePolicy(t *testing.T) {
	t.Parallel()
	wfStatus := domain.WfStatusRunning
	ms := &mockCallbackStore{
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-1", StepRef: "s1", Status: domain.StepFailed},
				{ID: "sr-2", StepRef: "s2", Status: domain.StepCompleted},
			}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "s1", OnFailure: domain.Continue},
				{StepRef: "s2"},
			}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, to domain.PipelineRunStatus, _ map[string]any) error {
			wfStatus = to
			return nil
		},
	}

	cb := newTestCallback(ms)
	wc := testWfCtx(
		&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning},
		[]domain.PipelineStep{
			{StepRef: "s1", OnFailure: domain.Continue},
			{StepRef: "s2"},
		},
	)
	require.NoError(t,
		cb.checkPipelineCompletion(context.
			Background(), "wr-1",
			wc))
	require.Equal(t, domain.
		WfStatusCompleted,
		wfStatus,
	)
}

func TestCheckPipelineCompletion_FailedWithoutContinue(t *testing.T) {
	t.Parallel()
	wfStatus := domain.WfStatusRunning
	ms := &mockCallbackStore{
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-1", StepRef: "s1", Status: domain.StepFailed},
				{ID: "sr-2", StepRef: "s2", Status: domain.StepCompleted},
			}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "s1", OnFailure: domain.FailPipeline},
				{StepRef: "s2"},
			}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, to domain.PipelineRunStatus, _ map[string]any) error {
			wfStatus = to
			return nil
		},
	}

	cb := newTestCallback(ms)
	wc := testWfCtx(
		&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning},
		[]domain.PipelineStep{
			{StepRef: "s1", OnFailure: domain.FailPipeline},
			{StepRef: "s2"},
		},
	)
	require.NoError(t,
		cb.checkPipelineCompletion(context.
			Background(), "wr-1",
			wc))
	require.Equal(t, domain.
		WfStatusFailed,
		wfStatus,
	)
}

func TestHasBlockingFailedStep(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "continue", OnFailure: domain.Continue},
		{StepRef: "continue-too", OnFailure: domain.Continue},
		{StepRef: "fail", OnFailure: domain.FailPipeline},
		{StepRef: "default"},
	}
	tests := []struct {
		name           string
		failedStepRefs []string
		want           bool
	}{
		{name: "no failed refs", failedStepRefs: nil, want: false},
		{name: "single continue failure", failedStepRefs: []string{"continue"}, want: false},
		{name: "single explicit failure", failedStepRefs: []string{"fail"}, want: true},
		{name: "single default failure", failedStepRefs: []string{"default"}, want: true},
		{name: "unknown failure blocks", failedStepRefs: []string{"missing"}, want: true},
		{name: "mixed continue and failure blocks", failedStepRefs: []string{"continue", "fail"}, want: true},
		{name: "all continue failures do not block", failedStepRefs: []string{"continue", "continue-too"}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := hasBlockingFailedStep(steps, tt.failedStepRefs)
			require.Equal(t, tt.
				want, got)
		})
	}
}

func BenchmarkHasBlockingFailedStep(b *testing.B) {
	steps := make([]domain.PipelineStep, 100)
	for i := range steps {
		steps[i] = domain.PipelineStep{
			StepRef:   fmt.Sprintf("step-%03d", i),
			OnFailure: domain.FailPipeline,
		}
	}
	steps[90].OnFailure = domain.Continue

	b.Run("no_failed_refs", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if hasBlockingFailedStep(steps, nil) {
				b.Fatal("expected no blocking failure")
			}
		}
	})
	b.Run("single_continue_failure", func(b *testing.B) {
		failedRefs := []string{"step-090"}
		b.ReportAllocs()
		for b.Loop() {
			if hasBlockingFailedStep(steps, failedRefs) {
				b.Fatal("expected continue failure to be ignored")
			}
		}
	})
	b.Run("single_blocking_failure", func(b *testing.B) {
		failedRefs := []string{"step-099"}
		b.ReportAllocs()
		for b.Loop() {
			if !hasBlockingFailedStep(steps, failedRefs) {
				b.Fatal("expected blocking failure")
			}
		}
	})
	b.Run("multiple_continue_failures", func(b *testing.B) {
		for i := range steps {
			steps[i].OnFailure = domain.Continue
		}
		failedRefs := []string{"step-010", "step-050", "step-090"}
		b.ReportAllocs()
		for b.Loop() {
			if hasBlockingFailedStep(steps, failedRefs) {
				b.Fatal("expected no blocking failure")
			}
		}
	})
}

func BenchmarkAggregateChildStepOutputs(b *testing.B) {
	stepRuns := make([]domain.PipelineStepRun, 1000)
	for i := range stepRuns {
		ref := fmt.Sprintf("step-%04d", i)
		stepRuns[i] = domain.PipelineStepRun{
			ID:      "sr-" + ref,
			StepRef: ref,
		}
		if i%2 == 0 {
			stepRuns[i].Output = json.RawMessage(`{"ok":true}`)
		}
	}

	b.ReportAllocs()
	for b.Loop() {
		output := aggregateChildStepOutputs(stepRuns)
		if len(output) == 0 {
			b.Fatal("expected aggregated output")
		}
	}
}

func TestAggregateChildStepOutputs_PIPE147(t *testing.T) {
	t.Parallel()
	output := aggregateChildStepOutputs([]domain.PipelineStepRun{
		{StepRef: `step-"a"`, Output: json.RawMessage(`{"a":1}`)},
		{StepRef: "empty"},
		{StepRef: "step-b", Output: json.RawMessage(`{"b":2}`)},
	})
	require.NotEmpty(t,
		output)

	var parsed map[string]json.RawMessage
	require.NoError(t,
		json.Unmarshal(output,
			&parsed,
		))
	require.Equal(t, `{"a":1}`,
		string(
			parsed[`step-"a"`]))

	if _, ok := parsed["empty"]; ok {
		require.Fail(t,

			"empty output should not be included")
	}
	require.Equal(t, `{"b":2}`,
		string(
			parsed["step-b"]),
	)
}

func TestAggregateChildStepOutputs_EscapedStepRefs(t *testing.T) {
	t.Parallel()
	output := aggregateChildStepOutputs([]domain.PipelineStepRun{
		{StepRef: "line\nbreak", Output: json.RawMessage(`{"line":true}`)},
		{StepRef: `slash\key`, Output: json.RawMessage(`{"slash":true}`)},
	})
	require.NotEmpty(t, output)

	var parsed map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(output, &parsed))
	require.Equal(t, `{"line":true}`, string(parsed["line\nbreak"]))
	require.Equal(t, `{"slash":true}`, string(parsed[`slash\key`]))
}

func TestAggregateChildStepOutputs_NoOutputs(t *testing.T) {
	t.Parallel()
	output := aggregateChildStepOutputs([]domain.PipelineStepRun{
		{StepRef: "a"},
		{StepRef: "b"},
	})
	require.Nil(t, output)
}

func TestSkipDependentSteps_TransitiveSkip(t *testing.T) {
	t.Parallel()
	skippedIDs := make(map[string]bool)
	ms := &mockCallbackStore{
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", PipelineVersion: 1}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "a"},
				{StepRef: "b", DependsOn: []string{"a"}},
				{StepRef: "c", DependsOn: []string{"b"}},
				{StepRef: "d"}, // Independent step.
			}, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-a", StepRef: "a", Status: domain.StepFailed},
				{ID: "sr-b", StepRef: "b", Status: domain.StepWaiting},
				{ID: "sr-c", StepRef: "c", Status: domain.StepPending},
				{ID: "sr-d", StepRef: "d", Status: domain.StepRunning},
			}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, id string, status domain.StepRunStatus, _ map[string]any) error {
			if status == domain.StepSkipped {
				skippedIDs[id] = true
			}
			return nil
		},
	}

	cb := newTestCallback(ms)
	wc := testWfCtx(
		&domain.PipelineRun{ProjectID: "proj-1", PipelineVersion: 1},
		[]domain.PipelineStep{
			{StepRef: "a"},
			{StepRef: "b", DependsOn: []string{"a"}},
			{StepRef: "c", DependsOn: []string{"b"}},
			{StepRef: "d"},
		},
	)
	require.NoError(t,
		cb.skipDependentSteps(context.
			Background(), "wr-1",
			wc,
			"a"))
	require.True(t, skippedIDs["sr-b"])
	require.True(t, skippedIDs["sr-c"])
	require.False(t, skippedIDs["sr-d"])
}

func TestDependentStepRefs_OrderedChain(t *testing.T) {
	t.Parallel()
	steps := benchmarkSkipDependentChain(1000)

	got := descendants(dependentsByRef(steps), "step-0500")
	require.Len(t, got,
		499)
	require.Equal(t, "step-0501",
		got[0])
	require.Equal(t, "step-0999",
		got[len(got)-1],
	)
}

func TestDependentStepRefs_RootFanOut(t *testing.T) {
	t.Parallel()
	steps := benchmarkSkipDependentFanOut(1000)

	got := descendants(dependentsByRef(steps), "root")
	require.Len(t, got,
		999)
	require.Equal(t, "step-0001",
		got[0])
	require.Equal(t, "step-0999",
		got[len(got)-1],
	)
}

func TestDependentStepRefs_UnorderedDAGFallsBack_PIPE014(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{
		{StepRef: "child", DependsOn: []string{"root"}},
		{StepRef: "root"},
	}

	got := descendants(dependentsByRef(steps), "root")
	want := []string{"child"}
	require.True(t, slices.
		Equal(got, want))
}

func BenchmarkSkipDependentSteps(b *testing.B) {
	benchmarks := []struct {
		name          string
		steps         []domain.PipelineStep
		failedStepRef string
		wantSkipped   int
	}{
		{
			name:          "chain100",
			steps:         benchmarkSkipDependentChain(100),
			failedStepRef: "step-0000",
			wantSkipped:   99,
		},
		{
			name:          "chain1000",
			steps:         benchmarkSkipDependentChain(1000),
			failedStepRef: "step-0000",
			wantSkipped:   999,
		},
		{
			name:          "fanout1000",
			steps:         benchmarkSkipDependentFanOut(1000),
			failedStepRef: "root",
			wantSkipped:   999,
		},
	}

	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			ms := &mockCallbackStore{
				skipStepRunsByRefsFn: func(_ context.Context, _ string, refs []string, _ time.Time) (store.SkippedSteps, error) {
					if len(refs) != bm.wantSkipped {
						b.Fatalf("skipped refs = %d, want %d", len(refs), bm.wantSkipped)
					}
					return store.SkippedSteps{Steps: int64(len(refs))}, nil
				},
			}
			cb := newTestCallback(ms)
			wc := testWfCtx(
				&domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning},
				bm.steps,
			)
			ctx := context.Background()

			b.ReportAllocs()
			for b.Loop() {
				if err := cb.skipDependentSteps(ctx, "wr-1", wc, bm.failedStepRef); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func benchmarkSkipDependentChain(n int) []domain.PipelineStep {
	steps := make([]domain.PipelineStep, n)
	for i := range steps {
		ref := fmt.Sprintf("step-%04d", i)
		steps[i] = domain.PipelineStep{StepRef: ref}
		if i > 0 {
			steps[i].DependsOn = []string{steps[i-1].StepRef}
		}
	}
	return steps
}

func benchmarkSkipDependentFanOut(n int) []domain.PipelineStep {
	steps := make([]domain.PipelineStep, n)
	steps[0] = domain.PipelineStep{StepRef: "root"}
	for i := 1; i < n; i++ {
		steps[i] = domain.PipelineStep{
			StepRef:   fmt.Sprintf("step-%04d", i),
			DependsOn: []string{"root"},
		}
	}
	return steps
}

func TestOnJobRunTerminal_UpdateStepStatusError(t *testing.T) {
	t.Parallel()
	ms := &mockCallbackStore{
		getStepRunByJobRunIDFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return &domain.PipelineStepRun{ID: "sr-1", PipelineRunID: "wr-1", StepRef: "s1", Status: domain.StepRunning}, nil
		},
		updateStepRunStatusFn: func(_ context.Context, _ string, _ domain.StepRunStatus, _ map[string]any) error {
			return errors.New("store error")
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1"}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{{StepRef: "s1"}}, nil
		},
	}

	cb := newTestCallback(ms)
	err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-1", PipelineStepRunID: "sr-1", Status: domain.RunStateCompleted})
	require.Error(t, err)
}

func TestOnStepCompleted_AdvancesPipeline(t *testing.T) {
	t.Parallel()

	var incrementedRef string

	ms := &mockCallbackStore{
		getPipelineStepRunFn: func(_ context.Context, id string) (*domain.PipelineStepRun, error) {
			if id == "sr-1" {
				return &domain.PipelineStepRun{ID: "sr-1", StepRef: "step-a", PipelineRunID: "wr-1", Status: domain.StepCompleted}, nil
			}
			return nil, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-1", StepRef: "step-a", PipelineRunID: "wr-1", Status: domain.StepCompleted},
				{ID: "sr-2", StepRef: "step-b", PipelineRunID: "wr-1", Status: domain.StepWaiting},
			}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "step-a"},
				{StepRef: "step-b", DependsOn: []string{"step-a"}},
			}, nil
		},
		incrementStepDepsFn: func(_ context.Context, _ string, completedRef string) ([]depResult, error) {
			incrementedRef = completedRef
			return []depResult{}, nil
		},
	}

	cb := newTestCallback(ms)
	cb.OnStepCompleted(context.Background(), "wr-1", "sr-1")
	require.Equal(t, "step-a",
		incrementedRef,
	)
}

func TestOnStepCompleted_StepNotFound(t *testing.T) {
	t.Parallel()

	ms := &mockCallbackStore{
		getPipelineStepRunFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return nil, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-other", StepRef: "step-b", PipelineRunID: "wr-1", Status: domain.StepCompleted},
			}, nil
		},
	}

	cb := newTestCallback(ms)
	// Should return cleanly without panic when step ID doesn't match.
	cb.OnStepCompleted(context.Background(), "wr-1", "sr-nonexistent")
}

func TestOnStepFailed_RespectsOnFailureContinue(t *testing.T) {
	t.Parallel()

	var pipelineFailed bool

	ms := &mockCallbackStore{
		getPipelineStepRunFn: func(_ context.Context, id string) (*domain.PipelineStepRun, error) {
			if id == "sr-1" {
				return &domain.PipelineStepRun{ID: "sr-1", StepRef: "step-a", PipelineRunID: "wr-1", Status: domain.StepFailed}, nil
			}
			return nil, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-1", StepRef: "step-a", PipelineRunID: "wr-1", Status: domain.StepFailed},
				{ID: "sr-2", StepRef: "step-b", PipelineRunID: "wr-1", Status: domain.StepCompleted},
			}, nil
		},
		getPipelineRunFn: func(_ context.Context, _ string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ProjectID: "proj-1", ID: "wr-1", PipelineID: "wf-1", Status: domain.WfStatusRunning}, nil
		},
		listStepsByPipelineVerFn: func(_ context.Context, _ string, _ int) ([]domain.PipelineStep, error) {
			return []domain.PipelineStep{
				{StepRef: "step-a", OnFailure: domain.Continue},
				{StepRef: "step-b"},
			}, nil
		},
		updatePipelineRunStatusFn: func(_ context.Context, _ string, _, to domain.PipelineRunStatus, _ map[string]any) error {
			if to == domain.WfStatusFailed {
				pipelineFailed = true
			}
			return nil
		},
		incrementStepDepsFn: func(_ context.Context, _ string, _ string) ([]depResult, error) {
			return []depResult{}, nil
		},
	}

	cb := newTestCallback(ms)
	cb.OnStepFailed(context.Background(), "wr-1", "sr-1")
	require.False(t, pipelineFailed)
}

func TestOnStepFailed_StepNotFound(t *testing.T) {
	t.Parallel()

	ms := &mockCallbackStore{
		getPipelineStepRunFn: func(_ context.Context, _ string) (*domain.PipelineStepRun, error) {
			return nil, nil
		},
		listStepRunsByPipelineRun: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return []domain.PipelineStepRun{
				{ID: "sr-other", StepRef: "step-b", PipelineRunID: "wr-1", Status: domain.StepRunning},
			}, nil
		},
	}

	cb := newTestCallback(ms)
	// Should return cleanly without panic when step ID doesn't match.
	cb.OnStepFailed(context.Background(), "wr-1", "sr-nonexistent")
}

func TestOnJobRunTerminal_ReleasesWaitingDependencyRuns(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-239 a waiting run is queued once its dependencies are met", func(t *testing.T) {
		t.Parallel()

		queuedRunID := ""
		ms := &mockCallbackStore{
			listDependentsByDependencyJobFn: func(_ context.Context, dependsOnJobID string) ([]domain.JobDependency, error) {
				require.Equal(t, "job-upstream",
					dependsOnJobID,
				)

				return []domain.JobDependency{{JobID: "job-downstream", DependsOnJobID: dependsOnJobID, Condition: "completed"}}, nil
			},
			listWaitingRunsByJobIDsFn: func(_ context.Context, jobIDs []string, _ int) ([]domain.JobRun, error) {
				require.False(t, len(jobIDs) != 1 ||
					jobIDs[0] != "job-downstream",
				)

				return []domain.JobRun{{ID: "run-waiting", JobID: "job-downstream", Status: domain.RunStateWaiting}}, nil
			},
			areJobDependenciesSatisfiedFn: func(_ context.Context, run *domain.JobRun) (bool, error) {
				require.Equal(t, "run-waiting",
					run.
						ID)

				return true, nil
			},
			updateRunStatusFn: func(_ context.Context, id string, from, to domain.RunStateName, _ map[string]any) error {
				require.False(t, from !=
					domain.RunStateWaiting ||
					to !=
						domain.RunStateQueued,
				)

				queuedRunID = id
				return nil
			},
		}

		cb := newTestCallback(ms)
		err := cb.OnJobRunTerminal(context.Background(), &domain.JobRun{ID: "run-upstream", JobID: "job-upstream", Status: domain.RunStateCompleted})
		require.NoError(t,
			err)
		require.Equal(t, "run-waiting",
			queuedRunID,
		)
	})
}

// A reaper pass hands the engine every run it ended in one call. Each run moves its step as it
// would through OnJobRunTerminal. Runs that cannot be recorded together are handed over one by
// one, and then the failure of one run does not keep the others from it.
func TestStepCallback_OnJobRunsTerminal(t *testing.T) {
	t.Parallel()

	t.Run("every run of the pass reaches its step and one failure is reported", func(t *testing.T) {
		t.Parallel()
		seen := map[string]int{}
		failing := errors.New("lock failed")
		ms := &mockCallbackStore{
			lockStepsErr: errors.New("the group is refused"),
			getStepRunByJobRunIDFn: func(_ context.Context, jobRunID string) (*domain.PipelineStepRun, error) {
				seen[jobRunID]++
				if jobRunID == "jr-bad" {
					return nil, failing
				}
				return &domain.PipelineStepRun{ID: "sr-" + jobRunID, PipelineRunID: "wr-1", StepRef: "a", Status: domain.StepCompleted}, nil
			},
		}
		runs := []*domain.JobRun{
			{ID: "jr-bad", Status: domain.RunStateExpired, PipelineStepRunID: "sr-bad"},
			{ID: "jr-ok", Status: domain.RunStateDeadLetter, PipelineStepRunID: "sr-ok"},
			{ID: "jr-free", Status: domain.RunStateExpired},
		}

		err := newTestCallback(ms).OnJobRunsTerminal(context.Background(), runs)

		require.ErrorIs(t, err, failing)
		assert.Equal(t, 1, seen["jr-bad"])
		assert.Equal(t, 1, seen["jr-ok"], "a run after the failed one still reaches its step")
		assert.Zero(t, seen["jr-free"], "a run outside a pipeline looks up no step")
	})

	t.Run("a pass that ended nothing is not an error", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, newTestCallback(&mockCallbackStore{}).OnJobRunsTerminal(context.Background(), nil))
	})

	t.Run("PIPE-254 the runs of one job outside a step release its dependents once", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		listed := map[string]int{}
		ms := &mockCallbackStore{
			listDependentsByDependencyJobFn: func(_ context.Context, jobID string) ([]domain.JobDependency, error) {
				mu.Lock()
				defer mu.Unlock()
				listed[jobID]++
				return nil, nil
			},
		}
		runs := []*domain.JobRun{
			{ID: "jr-1", JobID: "job-a", Status: domain.RunStateCompleted},
			{ID: "jr-2", JobID: "job-a", Status: domain.RunStateFailed},
			{ID: "jr-3", JobID: "job-b", Status: domain.RunStateCompleted},
			{ID: "jr-4", JobID: "job-c", Status: domain.RunStateRunning},
		}

		require.NoError(t, newTestCallback(ms).OnJobRunsTerminal(context.Background(), runs))

		assert.Equal(t, map[string]int{"job-a": 1, "job-b": 1}, listed, "a run that has not ended releases nothing")
	})
}
