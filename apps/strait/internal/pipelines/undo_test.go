package pipelines

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func undoTestRun() *domain.PipelineRun {
	return &domain.PipelineRun{ID: "wfr-1", ProjectID: testProjectID, Status: domain.WfStatusFailed}
}

// completedWork is the work of steps that all completed, with an output that names the step.
func completedWork(steps []domain.PipelineStep) []store.UndoStepWork {
	work := make([]store.UndoStepWork, len(steps))
	for i := range steps {
		work[i] = store.UndoStepWork{
			StepRunID: "sr-" + steps[i].StepRef, StepRef: steps[i].StepRef, Status: domain.StepCompleted,
			Output: json.RawMessage(`{"ref":"` + steps[i].StepRef + `"}`), Started: true,
		}
	}
	return work
}

func planRefs(plan *UndoPlan) []string {
	refs := make([]string, len(plan.Steps))
	for i := range plan.Steps {
		refs[i] = plan.Steps[i].StepRef
	}
	return refs
}

func undoChain(n int) []domain.PipelineStep {
	steps := make([]domain.PipelineStep, n)
	for i := range steps {
		steps[i] = graphStep(fmt.Sprintf("step-%04d", i))
		if i > 0 {
			steps[i].DependsOn = []string{steps[i-1].StepRef}
		}
	}
	return steps
}

func TestUndoPlan(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name  string
		steps []domain.PipelineStep
		// ended lists the steps that completed. Nil is all of them.
		ended []string
		want  []string
	}{
		{"PIPE-150 a chain is undone backwards", undoChain(3), nil, []string{"step-0002", "step-0001", "step-0000"}},
		{"PIPE-151 a step that never ran is not in the plan", undoChain(3), []string{"step-0000", "step-0001"}, []string{"step-0001", "step-0000"}},
		{
			"PIPE-151 a step with no undo job is not in the plan",
			[]domain.PipelineStep{graphStep("a"), {StepRef: "b", DependsOn: []string{"a"}}, graphStep("c", "b")},
			nil,
			[]string{"c", "a"},
		},
		{
			"PIPE-153 a diamond ends with its root",
			[]domain.PipelineStep{graphStep("a"), graphStep("b", "a"), graphStep("c", "a"), graphStep("d", "b", "c", "c")},
			nil,
			[]string{"d", "c", "b", "a"},
		},
		{
			"PIPE-153 a definition that lists a step before its dependency",
			[]domain.PipelineStep{graphStep("c", "b"), graphStep("a"), graphStep("b", "a")},
			nil,
			[]string{"c", "b", "a"},
		},
		{"PIPE-154 no step has an undo job", []domain.PipelineStep{{StepRef: "a"}}, nil, []string{}},
		{"PIPE-154 no steps", nil, nil, []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			work := completedWork(tc.steps)
			if tc.ended != nil {
				for i := range work {
					if !slices.Contains(tc.ended, work[i].StepRef) {
						work[i] = store.UndoStepWork{StepRunID: work[i].StepRunID, StepRef: work[i].StepRef, Status: domain.StepCanceled}
					}
				}
			}
			assert.Equal(t, tc.want, planRefs(NewUndoPlan(undoTestRun(), tc.steps, work)))
		})
	}

	t.Run("PIPE-152 an undo step gets the output of its step", func(t *testing.T) {
		t.Parallel()
		huge := json.RawMessage(`"` + strings.Repeat("x", 5*1024*1024) + `"`)
		for name, output := range map[string]json.RawMessage{"set": json.RawMessage(`{"charge":"ch_1"}`), "nil": nil, "huge": huge} {
			work := completedWork([]domain.PipelineStep{graphStep("a")})
			work[0].Output = output
			plan := NewUndoPlan(undoTestRun(), []domain.PipelineStep{graphStep("a")}, work)
			require.Len(t, plan.Steps, 1, name)
			assert.Equal(t, output, plan.Steps[0].OriginalOutput, name)
		}
	})

	t.Run("PIPE-155 an undo step keeps its own timeout", func(t *testing.T) {
		t.Parallel()
		step := graphStep("a")
		step.CompensationTimeoutSecs = 45
		steps := []domain.PipelineStep{step}
		plan := NewUndoPlan(undoTestRun(), steps, completedWork(steps))
		require.Len(t, plan.Steps, 1)
		assert.Equal(t, 45, plan.Steps[0].TimeoutSecs)
		assert.Equal(t, "undo-a", plan.Steps[0].CompensationJobID)
		assert.Equal(t, "sr-a", plan.Steps[0].StepRunID)
	})

	t.Run("PIPE-156 a hundred steps are undone in order", func(t *testing.T) {
		t.Parallel()
		steps := undoChain(100)
		refs := planRefs(NewUndoPlan(undoTestRun(), steps, completedWork(steps)))
		require.Len(t, refs, 100)
		assert.True(t, slices.IsSortedFunc(refs, func(a, b string) int { return strings.Compare(b, a) }))
	})

	t.Run("PIPE-157 the undo job of an undo job is not in the plan", func(t *testing.T) {
		t.Parallel()
		steps := []domain.PipelineStep{graphStep("a"), {StepRef: "undo-a"}}
		assert.Equal(t, []string{"a"}, planRefs(NewUndoPlan(undoTestRun(), steps, completedWork(steps))))
	})
}

// TestUndoPlan_WhatAStepLeftBehind holds the plan to rule 3 of specs/undo: a step that started and
// never answered is undone with no output, because its work may be in the world.
func TestUndoPlan_WhatAStepLeftBehind(t *testing.T) {
	t.Parallel()
	result := json.RawMessage(`{"charge":"ch_1"}`)
	for _, tc := range []struct {
		name   string
		work   store.UndoStepWork
		undo   bool
		output json.RawMessage
	}{
		{"never started", store.UndoStepWork{Status: domain.StepCanceled, State: domain.RunStateCanceled}, false, nil},
		{"started and canceled without an answer", store.UndoStepWork{Status: domain.StepCanceled, State: domain.RunStateCanceled, Started: true}, true, nil},
		{"answered late with a result", store.UndoStepWork{
			Status: domain.StepCanceled, State: domain.RunStateCanceled, Started: true,
			Late: json.RawMessage(`{"status":"completed","result":{"charge":"ch_1"}}`),
		}, true, result},
		{"answered late with a failure", store.UndoStepWork{
			Status: domain.StepCanceled, State: domain.RunStateCanceled, Started: true,
			Late: json.RawMessage(`{"status":"failed"}`),
		}, false, nil},
		{"its job completed after the run ended", store.UndoStepWork{
			Status: domain.StepCanceled, State: domain.RunStateCompleted, Started: true, Result: result,
		}, true, result},
		{"its job said that it failed", store.UndoStepWork{
			Status: domain.StepFailed, State: domain.RunStateDeadLetter, Started: true, FailureReason: domain.FailureReasonJobError,
		}, false, nil},
		{"its worker was lost", store.UndoStepWork{
			Status: domain.StepFailed, State: domain.RunStateDeadLetter, Started: true, FailureReason: domain.FailureReasonCrash,
		}, true, nil},
		{"its job timed out", store.UndoStepWork{Status: domain.StepFailed, State: domain.RunStateTimedOut, Started: true}, true, nil},
	} {
		t.Run("PIPE-151 "+tc.name, func(t *testing.T) {
			t.Parallel()
			tc.work.StepRunID, tc.work.StepRef = "sr-a", "a"
			plan := NewUndoPlan(undoTestRun(), []domain.PipelineStep{graphStep("a")}, []store.UndoStepWork{tc.work})
			if !tc.undo {
				assert.Empty(t, plan.Steps)
				return
			}
			require.Len(t, plan.Steps, 1)
			if tc.output == nil {
				assert.Empty(t, plan.Steps[0].OriginalOutput)
			} else {
				assert.JSONEq(t, string(tc.output), string(plan.Steps[0].OriginalOutput))
			}
		})
	}
}

// TestCheckUndoRequest_PIPE158 asks for the undo of a run in each state.
func TestCheckUndoRequest_PIPE158(t *testing.T) {
	t.Parallel()
	undoable := []domain.PipelineRunStatus{domain.WfStatusFailed, domain.WfStatusTimedOut, domain.WfStatusCanceled}
	for _, status := range []domain.PipelineRunStatus{
		domain.WfStatusRunning, domain.WfStatusPaused, domain.WfStatusCompleted,
		domain.WfStatusFailed, domain.WfStatusTimedOut, domain.WfStatusCanceled,
	} {
		for _, undo := range []domain.UndoState{domain.UndoNone, domain.UndoRunning, domain.UndoDone, domain.UndoFailed} {
			t.Run(fmt.Sprintf("PIPE-158 %s with undo %q", status, undo), func(t *testing.T) {
				t.Parallel()
				err := CheckUndoRequest(&domain.PipelineRun{ID: "wfr-1", Status: status, UndoState: undo})
				if undo == domain.UndoNone && slices.Contains(undoable, status) {
					require.NoError(t, err)
					return
				}
				require.ErrorIs(t, err, domain.ErrUndoRefused)
			})
		}
	}
	t.Run("PIPE-158 no run", func(t *testing.T) {
		t.Parallel()
		require.ErrorIs(t, CheckUndoRequest(nil), domain.ErrUndoRefused)
	})
}

func TestSavedUndoPlan(t *testing.T) {
	t.Parallel()
	step := graphStep("a")
	step.CompensationTimeoutSecs = 45
	run := undoTestRun()
	run.UndoState = domain.UndoFailed

	plan, err := SavedUndoPlan(run, []domain.PipelineStep{step}, []domain.CompensationRun{{
		StepRef: "a", StepRunID: "sr-a", CompensationJobID: "undo-a", JobRunID: "run-1",
		Status: domain.CompensationFailed, Error: "refund refused", Input: json.RawMessage(`{"original_step_output":{"charge":"ch_1"}}`),
	}})
	require.NoError(t, err)
	require.Len(t, plan.Steps, 1)
	assert.Equal(t, domain.UndoFailed, plan.UndoState)
	assert.Equal(t, 45, plan.Steps[0].TimeoutSecs)
	assert.Equal(t, domain.CompensationFailed, plan.Steps[0].Status)
	assert.Equal(t, "refund refused", plan.Steps[0].Error)
	assert.Equal(t, "run-1", plan.Steps[0].JobRunID)
	assert.JSONEq(t, `{"charge":"ch_1"}`, string(plan.Steps[0].OriginalOutput))
}

// TestUndoJobRun_RUNS349 pins that an undo job does not expire in the queue and is not bound to the
// deadline of the run it undoes: nothing else would undo the step.
func TestUndoJobRun_RUNS349(t *testing.T) {
	t.Parallel()
	step := graphStep("charge")
	step.CompensationTimeoutSecs = 45
	run := undoTestRun()
	run.Tags = map[string]string{"env": "prod"}
	run.TraceContext = map[string]string{"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", "tracestate": "vendor=value"}
	wc := testWfCtx(run, []domain.PipelineStep{step})

	job, err := (&StepCallback{}).undoJobRun(t.Context(), wc, &domain.CompensationRun{
		ID: "cr-1", StepRunID: "sr-1", StepRef: "charge", CompensationJobID: "job-refund", Input: json.RawMessage(`{"step_ref":"charge"}`),
	})
	require.NoError(t, err)

	assert.Equal(t, "job-refund", job.JobID)
	assert.Equal(t, testProjectID, job.ProjectID)
	assert.Equal(t, domain.TriggerPipeline, job.TriggeredBy)
	assert.Equal(t, 45, job.TimeoutSecsOverride)
	assert.Equal(t, run.Tags, job.Tags)
	assert.JSONEq(t, `{"step_ref":"charge"}`, string(job.Payload))
	assert.Equal(t, "wfr-1", job.Metadata[domain.RunMetadataCompensationPipelineRunID])
	assert.Equal(t, "cr-1", job.Metadata[domain.RunMetadataCompensationRunID])
	assert.Equal(t, run.TraceContext["traceparent"], job.Metadata[domain.RunMetadataTraceParent], "OBS-013: the undo is in the trace of its run")
	assert.Equal(t, "vendor=value", job.Metadata[domain.RunMetadataTraceState])
	assert.Nil(t, job.ExpiresAt)
	assert.Empty(t, job.PipelineStepRunID, "a step run would hand it the deadline of the pipeline run")
	assert.Zero(t, job.JobVersion, "the insert pins the current version")
	assert.True(t, isCompensationJobRun(job))
	assert.False(t, isCompensationJobRun(&domain.JobRun{}))
	assert.False(t, isCompensationJobRun(nil))
}

func FuzzUndoPlan_ReverseOrder(f *testing.F) {
	f.Add(uint8(3), "a,b,c", ",a,b")
	f.Add(uint8(5), "a,b,c,d,e", ",a,a,b,c")
	f.Add(uint8(1), "x", "")

	f.Fuzz(func(_ *testing.T, numSteps uint8, refsCSV, depsCSV string) {
		refs, deps := strings.Split(refsCSV, ","), strings.Split(depsCSV, ",")
		if numSteps == 0 || numSteps > 20 || len(refs) < int(numSteps) {
			return
		}
		steps := make([]domain.PipelineStep, numSteps)
		for i := range steps {
			steps[i] = graphStep(refs[i])
			if i < len(deps) && deps[i] != "" {
				steps[i].DependsOn = []string{deps[i]}
			}
		}
		// Must never panic, also on a graph that validation would refuse.
		_ = NewUndoPlan(undoTestRun(), steps, completedWork(steps))
	})
}

func TestBuildTopologicalOrder_Deterministic(t *testing.T) {
	t.Parallel()
	steps := []domain.PipelineStep{{StepRef: "c"}, {StepRef: "a"}, {StepRef: "b"}}
	for range 10 {
		rand.Shuffle(len(steps), func(i, j int) { steps[i], steps[j] = steps[j], steps[i] })
		order := topoRefs(steps)
		assert.True(t, slices.IsSorted(order), "order %v depends on the order of the definition", order)
	}
}

func TestBuildTopologicalOrder_DuplicateDependencyRefs(t *testing.T) {
	t.Parallel()
	assert.Equal(t, []string{"a", "b"}, topoRefs([]domain.PipelineStep{
		{StepRef: "a"}, {StepRef: "b", DependsOn: []string{"a", "a"}},
	}))
}

func BenchmarkUndoPlan_Chain1000(b *testing.B) {
	steps := undoChain(1000)
	work := completedWork(steps)
	run := undoTestRun()
	b.ReportAllocs()
	for b.Loop() {
		if plan := NewUndoPlan(run, steps, work); len(plan.Steps) != len(steps) {
			b.Fatalf("plan length = %d, want %d", len(plan.Steps), len(steps))
		}
	}
}
