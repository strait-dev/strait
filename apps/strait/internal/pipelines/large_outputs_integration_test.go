//go:build integration

package pipelines_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/bigvalue"
	"strait/internal/bigvalue/blobfake"
	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// valueStack is a timerStack whose engine keeps large values in object storage.
type valueStack struct {
	*timerStack
	s3     *blobfake.S3
	values *bigvalue.Values
}

func newValueStack(t *testing.T) *valueStack {
	t.Helper()
	s := &valueStack{timerStack: newTimerStack(t), s3: blobfake.New()}
	objects, err := bigvalue.NewS3Objects(s.s3, bigvalue.S3Options{Bucket: "values"})
	require.NoError(t, err)
	s.values, err = bigvalue.New(store.NewScopedPool(s.db.Pool, s.db.Pool, false), objects, bigvalue.Options{})
	require.NoError(t, err)
	s.engine.WithValues(s.values)
	return s
}

// keep stores result as the job run keeps it, the way the worker does before the run ends.
func (s *valueStack) keep(t *testing.T, jobRunID, result string) domain.ValueRef {
	t.Helper()
	owner := bigvalue.Run(s.project, jobRunID)
	ref, err := s.values.Save(t.Context(), owner, []byte(result))
	require.NoError(t, err)
	require.NoError(t, s.values.TakeResult(t.Context(), owner, ref))
	return ref
}

// endWith ends the job run of a step in the database with result, by reference when it is large, and
// returns the run as the engine hears of it.
func (s *valueStack) endWith(t *testing.T, jobRunID, result string) *domain.JobRun {
	t.Helper()
	ctx := context.Background()
	s.begin(t, jobRunID, time.Minute)
	fields := map[string]any{"finished_at": time.Now()}
	if len(result) > domain.InlineValueLimit {
		fields["result_ref"] = new(s.keep(t, jobRunID, result))
	} else {
		fields["result"] = json.RawMessage(result)
	}
	require.NoError(t, s.queries.UpdateRunStatus(ctx, jobRunID, domain.RunStateRunning, domain.RunStateCompleted, fields))
	run, err := s.queries.GetRun(ctx, jobRunID)
	require.NoError(t, err)
	return run
}

func (s *valueStack) complete(t *testing.T, pipelineRunID, ref, result string) {
	t.Helper()
	jobRunID := s.step(t, pipelineRunID, ref).JobRunID
	require.NotEmpty(t, jobRunID, ref)
	require.NoError(t, s.callback.OnJobRunTerminal(context.Background(), s.endWith(t, jobRunID, result)))
}

// payload is what a worker reads as the payload of the job run.
func (s *valueStack) payload(t *testing.T, jobRunID string) map[string]json.RawMessage {
	t.Helper()
	run, err := s.queries.GetRun(context.Background(), jobRunID)
	require.NoError(t, err)
	data := []byte(run.Payload)
	if run.PayloadRef != nil {
		assert.Empty(t, run.Payload)
		data, err = s.values.Load(t.Context(), bigvalue.Run(s.project, jobRunID), *run.PayloadRef)
		require.NoError(t, err)
	}
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &fields))
	return fields
}

// parents are the outputs of the dependencies a step got.
func (s *valueStack) parents(t *testing.T, pipelineRunID, ref string) map[string]json.RawMessage {
	t.Helper()
	step := s.step(t, pipelineRunID, ref)
	require.Equal(t, domain.StepRunning, step.Status)
	var outputs map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(s.payload(t, step.JobRunID)["parent_outputs"], &outputs))
	return outputs
}

// owners are the rows that refer to the value.
func (s *valueStack) owners(t *testing.T, ref domain.ValueRef) []string {
	t.Helper()
	id, err := store.BigValueID(s.project, ref.Key)
	require.NoError(t, err)
	rows, err := s.db.Pool.Query(context.Background(), `SELECT owner_id::text FROM big_value_refs WHERE value_id = $1`, id)
	require.NoError(t, err)
	owners, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return owners
}

// sweep ends every grace period and deletes what nothing refers to. It returns how many values are left.
func (s *valueStack) sweep(t *testing.T) int {
	t.Helper()
	ctx := context.Background()
	_, err := s.db.Pool.Exec(ctx, `UPDATE big_values SET sweep_after = now() - interval '1 second',
		upload_ends_at = now() - interval '1 second' WHERE sweep_after IS NOT NULL`)
	require.NoError(t, err)
	_, err = s.values.Sweep(store.PlatformContext(ctx, store.PlatformScheduler), 1000)
	require.NoError(t, err)
	var left int
	require.NoError(t, s.db.Pool.QueryRow(ctx, `SELECT count(*) FROM big_values WHERE state <> 'deleting'`).Scan(&left))
	return left
}

// forgetJobRuns deletes the job runs of the project that ended, as their retention does, with their references.
func (s *valueStack) forgetJobRuns(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	_, err := s.db.Pool.Exec(ctx, `UPDATE runs SET finished_at = now() - interval '30 days' WHERE kind = 'job' AND finished_at IS NOT NULL`)
	require.NoError(t, err)
	old := time.Now().Add(-24 * time.Hour)
	deleted, err := s.queries.DeleteRetainedRuns(ctx, projectScope(t, s.project), store.RunRetentionCutoffs{Finished: old, DeadLetter: old}, 1000)
	require.NoError(t, err)
	require.Positive(t, deleted)
}

func blobOf(size int) string {
	return `{"blob":"` + strings.Repeat("x", size-len(`{"blob":""}`)) + `"}`
}

const largeResult = domain.InlineValueLimit + 1

func TestConform_LargeStepOutput_PIPE051(t *testing.T) {
	ctx := context.Background()

	for name, size := range map[string]int{
		"at 256 KB":        domain.InlineValueLimit,
		"one byte over it": largeResult,
		"of 5 MB":          5 << 20,
	} {
		t.Run("PIPE-051 a result "+name+" reaches the next step and is stored in its place", func(t *testing.T) {
			s := newValueStack(t)
			run := s.run(t, jobStep("big"), jobStep("next", "big"))
			result := blobOf(size)
			s.complete(t, run.ID, "big", result)

			big := s.step(t, run.ID, "big")
			require.Equal(t, domain.StepCompleted, big.Status)
			assert.JSONEq(t, result, string(s.parents(t, run.ID, "next")["big"]))
			if size <= domain.InlineValueLimit {
				assert.JSONEq(t, result, string(big.Output))
				assert.Nil(t, big.OutputRef)
				return
			}
			assert.Empty(t, big.Output, "the row holds only the reference")
			require.NotNil(t, big.OutputRef)
			assert.EqualValues(t, size, big.OutputRef.Size)
			assert.ElementsMatch(t, []string{big.ID, big.JobRunID}, s.owners(t, *big.OutputRef))

			s.complete(t, run.ID, "next", `{}`)
			s.forgetJobRuns(t)
			assert.Equal(t, 1, s.sweep(t), "the output outlives its job run and the payload goes with its own")
			kept, err := s.values.Load(t.Context(), bigvalue.Step(s.project, big.ID), *big.OutputRef)
			require.NoError(t, err)
			assert.Equal(t, result, string(kept))
		})
	}

	t.Run("PIPE-051 a fan out gives each step a payload of its own and a fan in reads every output", func(t *testing.T) {
		s := newValueStack(t)
		run := s.run(t, jobStep("big"), jobStep("l", "big"), jobStep("r", "big"), jobStep("in", "l", "r", "big"))
		s.complete(t, run.ID, "big", blobOf(largeResult))
		for _, ref := range []string{"l", "r"} {
			assert.JSONEq(t, blobOf(largeResult), string(s.parents(t, run.ID, ref)["big"]))
		}
		s.complete(t, run.ID, "l", blobOf(largeResult+5))
		s.complete(t, run.ID, "r", `{"small":true}`)

		outputs := s.parents(t, run.ID, "in")
		assert.JSONEq(t, blobOf(largeResult), string(outputs["big"]))
		assert.JSONEq(t, blobOf(largeResult+5), string(outputs["l"]))
		assert.JSONEq(t, `{"small":true}`, string(outputs["r"]))
	})

	t.Run("PIPE-051 a transform reads the large result and stores what it returns by its size", func(t *testing.T) {
		s := newValueStack(t)
		small, large := jobStep("small"), jobStep("large")
		small.OutputTransform, large.OutputTransform = "id", "inner"
		run := s.run(t, small, large, jobStep("next", "small", "large"))
		s.complete(t, run.ID, "small", `{"id":"s-1","pad":`+blobOf(largeResult)+`}`)
		s.complete(t, run.ID, "large", `{"inner":`+blobOf(largeResult)+`}`)

		assert.JSONEq(t, `"s-1"`, string(s.step(t, run.ID, "small").Output))
		step := s.step(t, run.ID, "large")
		require.NotNil(t, step.OutputRef)
		assert.Equal(t, []string{step.ID}, s.owners(t, *step.OutputRef), "the transformed value belongs to the step alone")
		outputs := s.parents(t, run.ID, "next")
		assert.JSONEq(t, `"s-1"`, string(outputs["small"]))
		assert.JSONEq(t, blobOf(largeResult), string(outputs["large"]))
	})

	t.Run("PIPE-051 steps that end together keep their large results", func(t *testing.T) {
		s := newValueStack(t)
		s.callback.WithHandoffGroups()
		var runs []*domain.JobRun
		var ids []string
		for _, result := range []string{blobOf(largeResult), `{"n":1}`, blobOf(largeResult + 1), `{"n":2}`} {
			run := s.run(t, jobStep("a"), jobStep("b", "a"))
			ids = append(ids, run.ID)
			runs = append(runs, s.endWith(t, s.step(t, run.ID, "a").JobRunID, result))
		}
		require.NoError(t, s.callback.OnJobRunsTerminal(ctx, runs))
		assert.JSONEq(t, blobOf(largeResult), string(s.parents(t, ids[0], "b")["a"]))
		assert.JSONEq(t, `{"n":1}`, string(s.parents(t, ids[1], "b")["a"]))
		assert.JSONEq(t, blobOf(largeResult+1), string(s.parents(t, ids[2], "b")["a"]))
	})

	t.Run("PIPE-051 a group that needs a large output records its ends alone", func(t *testing.T) {
		s := newValueStack(t)
		var runs []*domain.JobRun
		var ids []string
		for range 2 {
			run := s.run(t, jobStep("big"), jobStep("small"), jobStep("in", "big", "small"))
			s.complete(t, run.ID, "big", blobOf(largeResult))
			ids = append(ids, run.ID)
			runs = append(runs, s.endWith(t, s.step(t, run.ID, "small").JobRunID, `{"n":1}`))
		}
		require.NoError(t, s.callback.OnJobRunsTerminal(ctx, runs))
		for _, id := range ids {
			assert.JSONEq(t, blobOf(largeResult), string(s.parents(t, id, "in")["big"]))
		}
	})

	t.Run("PIPE-051 a step completed by hand keeps a large result", func(t *testing.T) {
		s := newValueStack(t)
		run := s.run(t, jobStep("first"), jobStep("by-hand", "first"), jobStep("next", "by-hand"))
		require.NoError(t, s.callback.ForceCompleteStep(ctx, run.ID, "by-hand", json.RawMessage(blobOf(largeResult))))
		step := s.step(t, run.ID, "by-hand")
		assert.Equal(t, domain.StepCompleted, step.Status)
		require.NotNil(t, step.OutputRef)
		assert.Equal(t, []string{step.ID}, s.owners(t, *step.OutputRef))
		assert.JSONEq(t, blobOf(largeResult), string(s.parents(t, run.ID, "next")["by-hand"]))
	})

	t.Run("PIPE-051 the event of a step carries its whole large output", func(t *testing.T) {
		s := newValueStack(t)
		emit := jobStep("emit")
		emit.EventEmitKey = "order.ready"
		run := s.run(t, emit, domain.PipelineStep{StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "order.ready", EventTimeoutSecs: 600})
		s.complete(t, run.ID, "emit", blobOf(largeResult))
		require.Positive(t, s.fire(t, store.TimerEventDelivery, store.TimerEventMatch))
		s.fireDue(t)
		wait := s.step(t, run.ID, "wait")
		assert.Equal(t, domain.StepCompleted, wait.Status)
		assert.JSONEq(t, blobOf(largeResult), string(wait.Output))
	})
}

func TestConform_LargeStepOutputRetry_PIPE051(t *testing.T) {
	ctx := context.Background()
	retries := map[string]func(*valueStack, string) (*domain.PipelineRun, error){
		"retry": func(s *valueStack, id string) (*domain.PipelineRun, error) { return s.engine.RetryPipelineRun(ctx, id) },
		"replay": func(s *valueStack, id string) (*domain.PipelineRun, error) {
			return s.engine.ReplayPipelineSteps(ctx, id, "next")
		},
	}
	failed := func(t *testing.T, s *valueStack) *domain.PipelineRun {
		t.Helper()
		run := s.run(t, jobStep("big"), jobStep("next", "big"))
		s.complete(t, run.ID, "big", blobOf(largeResult))
		s.finish(t, run.ID, "next", domain.RunStateFailed, "")
		require.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
		return run
	}
	for name, retry := range retries {
		t.Run("PIPE-051 a "+name+" carries a large output and keeps it when the first run is deleted", func(t *testing.T) {
			s := newValueStack(t)
			original := failed(t, s)

			again, err := retry(s, original.ID)
			require.NoError(t, err)

			carried := s.step(t, again.ID, "big")
			require.NotNil(t, carried.OutputRef)
			first := s.step(t, original.ID, "big")
			assert.ElementsMatch(t, []string{first.JobRunID, first.ID, carried.ID}, s.owners(t, *carried.OutputRef))
			assert.JSONEq(t, blobOf(largeResult), string(s.parents(t, again.ID, "next")["big"]))

			s.forgetJobRuns(t)
			_, err = s.db.Pool.Exec(ctx, `UPDATE runs SET finished_at = now() - interval '30 days' WHERE id = $1`, original.ID)
			require.NoError(t, err)
			deleted, err := s.queries.DeleteRetainedPipelineRuns(ctx, projectScope(t, s.project), time.Now().Add(-24*time.Hour), 10)
			require.NoError(t, err)
			require.EqualValues(t, 1, deleted)
			assert.Equal(t, []string{carried.ID}, s.owners(t, *carried.OutputRef))
			s.sweep(t)

			s.finish(t, again.ID, "next", domain.RunStateFailed, "")
			third, err := s.engine.RetryPipelineRun(ctx, again.ID)
			require.NoError(t, err)
			assert.JSONEq(t, blobOf(largeResult), string(s.parents(t, third.ID, "next")["big"]))
		})
	}
}

func TestConform_LargeStepOutputNested_PIPE051(t *testing.T) {
	ctx := context.Background()
	s := newValueStack(t)
	child := testutil.MustCreatePipeline(t, ctx, s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
	for _, step := range []domain.PipelineStep{jobStep("in"), jobStep("out", "in")} {
		step.PipelineID, step.JobID = child.ID, s.jobID
		require.NoError(t, testutil.AddPipelineStep(ctx, s.queries, &step))
	}
	run := s.run(t, jobStep("big"),
		domain.PipelineStep{StepRef: "sub", StepType: domain.PipelineStepTypeSubPipeline, SubPipelineID: child.ID, DependsOn: []string{"big"}},
		jobStep("after", "sub"))
	s.complete(t, run.ID, "big", blobOf(largeResult))

	childRun := s.childOf(t, run.ID)
	var got struct {
		Big json.RawMessage `json:"big"`
	}
	require.NoError(t, json.Unmarshal(s.payload(t, s.step(t, childRun.ID, "in").JobRunID)["parent_outputs"], &got))
	assert.JSONEq(t, blobOf(largeResult), string(got.Big), "PIPE-051 the child run gets the large output of its parent")
	s.complete(t, childRun.ID, "in", blobOf(largeResult+1))
	s.complete(t, childRun.ID, "out", blobOf(largeResult+2))

	sub := s.step(t, run.ID, "sub")
	require.Equal(t, domain.StepCompleted, sub.Status)
	require.NotNil(t, sub.OutputRef)
	assert.Equal(t, []string{sub.ID}, s.owners(t, *sub.OutputRef))
	var outputs map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(s.parents(t, run.ID, "after")["sub"], &outputs))
	assert.JSONEq(t, blobOf(largeResult+1), string(outputs["in"]), "PIPE-051 the step after the child gets its large outputs")
	assert.JSONEq(t, blobOf(largeResult+2), string(outputs["out"]))
}

func TestConform_LargeStepOutputUndo_PIPE051(t *testing.T) {
	ctx := context.Background()

	original := func(t *testing.T, s *valueStack, step domain.CompensationRun) string {
		t.Helper()
		return string(s.payload(t, step.JobRunID)["original_step_output"])
	}

	t.Run("PIPE-051 an undo job gets the large output and the undo step keeps it and the large result of the job", func(t *testing.T) {
		s := newValueStack(t)
		s.undoOnFailure = true
		run := s.run(t, s.undoable(t, "a"), s.undoable(t, "b", "a"), jobStep("bad", "b"))
		s.complete(t, run.ID, "a", blobOf(largeResult))
		s.complete(t, run.ID, "b", blobOf(largeResult+1))
		s.finish(t, run.ID, "bad", domain.RunStateFailed, "")
		require.Equal(t, 1, s.due(t))

		steps := s.undoStepsOf(t, run.ID)
		require.Equal(t, []string{"b", "a"}, lo.Map(steps, func(step domain.CompensationRun, _ int) string { return step.StepRef }))
		require.NotNil(t, steps[0].OriginalOutputRef)
		assert.Less(t, len(steps[0].Input), 1024, "the saved input leaves the output out")
		assert.JSONEq(t, blobOf(largeResult+1), original(t, s, steps[0]))

		ended := s.endWith(t, steps[0].JobRunID, blobOf(largeResult+2))
		require.NoError(t, s.callback.OnJobRunTerminal(ctx, ended))
		require.Equal(t, 1, s.due(t))
		steps = s.undoStepsOf(t, run.ID)
		require.Equal(t, domain.CompensationCompleted, steps[0].Status)
		require.NotNil(t, steps[0].OutputRef)
		assert.ElementsMatch(t, []string{steps[0].ID, steps[0].JobRunID}, s.owners(t, *steps[0].OutputRef))
		assert.JSONEq(t, blobOf(largeResult), original(t, s, steps[1]), "a later firing reads it as the undo step")
		s.finishUndo(t, run.ID, "a", domain.RunStateCompleted)
		assert.Equal(t, domain.UndoDone, s.undoState(t, run.ID))

		loaded, err := s.queries.ListStepsByPipelineVersion(ctx, run.PipelineID, run.PipelineVersion)
		require.NoError(t, err)
		plan, err := pipelines.SavedUndoPlan(s.load(t, run.ID), loaded, steps)
		require.NoError(t, err)
		assert.Equal(t, steps[0].OriginalOutputRef, plan.Steps[0].OriginalOutputRef)
	})

	t.Run("PIPE-051 the large result that came after a cancel is undone", func(t *testing.T) {
		s := newValueStack(t)
		run := s.run(t, s.undoable(t, "late"))
		jobRunID := s.step(t, run.ID, "late").JobRunID
		s.begin(t, jobRunID, time.Hour)
		_, err := s.cancelRuns(ctx, run.ID)
		require.NoError(t, err)
		late, err := json.Marshal(map[string]any{"status": "completed", "result_ref": s.keep(t, jobRunID, blobOf(largeResult))})
		require.NoError(t, err)
		kept, err := s.queries.RecordLateRunResult(ctx, projectScope(t, s.project), jobRunID, 1, late)
		require.NoError(t, err)
		require.True(t, kept)

		require.Equal(t, 1, s.fire(t, store.TimerUndo))
		steps := s.undoStepsOf(t, run.ID)
		require.Len(t, steps, 1)
		require.Equal(t, domain.CompensationRunning, steps[0].Status)
		assert.JSONEq(t, blobOf(largeResult), original(t, s, steps[0]))
	})
}

func TestConform_LargeStepOutputRelease_PIPE051(t *testing.T) {
	ctx := context.Background()
	for name, remove := range map[string]func(*testing.T, *valueStack, *domain.PipelineRun){
		"retention of its run": func(t *testing.T, s *valueStack, run *domain.PipelineRun) {
			t.Helper()
			_, err := s.db.Pool.Exec(ctx, `UPDATE runs SET finished_at = now() - interval '30 days' WHERE id = $1`, run.ID)
			require.NoError(t, err)
			deleted, err := s.queries.DeleteRetainedPipelineRuns(ctx, projectScope(t, s.project), time.Now().Add(-24*time.Hour), 10)
			require.NoError(t, err)
			require.EqualValues(t, 1, deleted)
		},
		"delete of its pipeline": func(t *testing.T, s *valueStack, run *domain.PipelineRun) {
			t.Helper()
			require.NoError(t, s.queries.DeletePipeline(ctx, run.PipelineID))
		},
	} {
		t.Run("PIPE-051 the "+name+" lets go of the outputs of steps and undo steps", func(t *testing.T) {
			s := newValueStack(t)
			s.undoOnFailure = true
			// The steps do not depend on each other: the model check reads dependencies from the pipeline's
			// version, which the delete removes.
			run := s.run(t, s.undoable(t, "a"), jobStep("bad"))
			s.complete(t, run.ID, "a", blobOf(largeResult))
			s.finish(t, run.ID, "bad", domain.RunStateFailed, "")
			require.Equal(t, 1, s.due(t))
			s.finishUndo(t, run.ID, "a", domain.RunStateCompleted)
			s.forgetJobRuns(t)
			require.Equal(t, 1, s.sweep(t), "the step and its undo step keep the output")

			remove(t, s, run)

			assert.Zero(t, s.sweep(t))
			assert.Empty(t, s.s3.Names(), "nothing is left in object storage")
		})
	}
}

func TestConform_LargeStepOutputStorageFails_PIPE051(t *testing.T) {
	ctx := context.Background()
	down := errors.New("storage is down")

	t.Run("PIPE-051 a step waits for storage that does not answer and uses up no retry", func(t *testing.T) {
		s := newValueStack(t)
		run := s.run(t, jobStep("big"), jobStep("next", "big"))
		big := s.step(t, run.ID, "big")
		ended := s.endWith(t, big.JobRunID, blobOf(largeResult))
		s.s3.Fail(down)
		require.ErrorIs(t, s.callback.OnJobRunTerminal(ctx, ended), down)

		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "big").Status, "nothing of the transition is left")
		for range 3 {
			require.Equal(t, 1, s.fire(t, store.TimerStepAdvance))
			assert.Zero(t, s.attempts(t, store.TimerStepAdvance, big.ID))
		}
		assert.Empty(t, s.deadLetters(t))

		s.s3.Fail(nil)
		require.Equal(t, 1, s.fire(t, store.TimerStepAdvance))
		assert.JSONEq(t, blobOf(largeResult), string(s.parents(t, run.ID, "next")["big"]))
	})

	t.Run("PIPE-051 a payload that storage does not take stays in the row", func(t *testing.T) {
		s := newValueStack(t)
		half := blobOf(domain.InlineValueLimit - 10)
		run := s.run(t, jobStep("a"), jobStep("b"), jobStep("next", "a", "b"))
		s.s3.Fail(down)
		s.complete(t, run.ID, "a", half)
		s.complete(t, run.ID, "b", half)
		next, err := s.queries.GetRun(ctx, s.step(t, run.ID, "next").JobRunID)
		require.NoError(t, err)
		assert.Nil(t, next.PayloadRef)
		assert.JSONEq(t, half, string(s.parents(t, run.ID, "next")["b"]))
	})

	t.Run("PIPE-051 an engine without object storage never drops an output that is a reference", func(t *testing.T) {
		s := newValueStack(t)
		run := s.run(t, jobStep("big"), jobStep("next", "big"))
		ended := s.endWith(t, s.step(t, run.ID, "big").JobRunID, blobOf(largeResult))
		_, without := newPipelineStack(s.queries, s.queue, slog.New(slog.DiscardHandler))
		require.ErrorIs(t, without.OnJobRunTerminal(ctx, ended), store.ErrBlobStoreNotConfigured)
		assert.Empty(t, s.step(t, run.ID, "next").JobRunID)
	})

	t.Run("PIPE-051 a step cannot end with a value of another run", func(t *testing.T) {
		s := newValueStack(t)
		other := s.run(t, jobStep("theirs"))
		ref := s.keep(t, s.step(t, other.ID, "theirs").JobRunID, blobOf(largeResult))
		run := s.run(t, jobStep("mine"), jobStep("next", "mine"))
		mine := s.step(t, run.ID, "mine")
		require.ErrorIs(t, s.callback.OnJobRunTerminal(ctx, &domain.JobRun{
			ID: mine.JobRunID, JobID: s.jobID, ProjectID: s.project, PipelineStepRunID: mine.ID,
			Status: domain.RunStateCompleted, ResultRef: &ref,
		}), store.ErrBlobNotFound)
		assert.Nil(t, s.step(t, run.ID, "mine").OutputRef)
	})
}

// A small result takes the statements it took before: object storage only costs the steps that use it.
func TestLargeValuesCostSmallResultsNothing_PIPE051(t *testing.T) {
	ctx := context.Background()
	s := newValueStack(t)
	counter := &sqlLog{}
	pool, err := s.db.TracedPool(ctx, counter)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	q := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{ConsumerName: "value-statements"})
	count := func(values bool) (statements int64) {
		engine, callback := newPipelineStack(store.New(pool), q, slog.New(slog.DiscardHandler))
		if values {
			engine.WithValues(s.values)
		}
		for range 2 { // The first enqueue creates the queue route.
			run := s.run(t, jobStep("a"), jobStep("b", "a"))
			ended := s.endWith(t, s.step(t, run.ID, "a").JobRunID, `{"n":1}`)
			counter.reset()
			require.NoError(t, callback.OnJobRunTerminal(ctx, ended))
			statements = counter.Statements()
		}
		return statements
	}
	without, with := count(false), count(true)
	assert.Equal(t, without, with, "%s", counter.summary())
	assert.LessOrEqual(t, with, int64(chainFirstEndStatements))
}
