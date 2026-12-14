//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

// undoRefs are the steps of an undo test in the order they run. The undo takes them back last first.
var undoRefs = []string{"one", "two", "three"}

// undoRig is a pipeline whose fourth step always fails, so its undo starts by itself.
type undoRig struct {
	s          *Stack
	pipelineID string
	// undo is the endpoint of the undo job of each step. It dedupes nothing, so a second call shows.
	undo map[string]*Endpoint
}

func newUndoRig(ctx context.Context, t *testing.T, s *Stack, name string) *undoRig {
	t.Helper()
	require.NoError(t, s.ensureProject(ctx))
	rig := &undoRig{s: s, undo: map[string]*Endpoint{}}
	failing, err := s.CreateJobWith(ctx, JobSpec{Name: name + "-fails", MaxAttempts: 1},
		JobOptions{EndpointURL: s.NewEndpoint(EndpointConfig{FailAttempts: 1000}).URL()})
	require.NoError(t, err)

	steps := make([]map[string]any, 0, len(undoRefs)+1)
	var after []string
	for _, ref := range undoRefs {
		work, err := s.CreateJobWith(ctx, JobSpec{Name: name + "-" + ref}, JobOptions{})
		require.NoError(t, err)
		rig.undo[ref] = s.NewEndpoint(EndpointConfig{})
		undo, err := s.CreateJobWith(ctx, JobSpec{Name: name + "-undo-" + ref}, JobOptions{EndpointURL: rig.undo[ref].URL()})
		require.NoError(t, err)
		steps = append(steps, map[string]any{"step_ref": ref, "job_id": work, "compensation_job_id": undo, "depends_on": after})
		after = []string{ref}
	}
	steps = append(steps, map[string]any{"step_ref": "fails", "job_id": failing, "depends_on": after})

	var out struct {
		ID string `json:"id"`
	}
	status, err := s.post(ctx, "/v1/pipelines/", "", map[string]any{
		"project_id": s.projectID, "name": name, "slug": name, "undo_on_failure": true, "steps": steps,
	}, &out)
	require.NoError(t, err)
	require.NotEmpty(t, out.ID, "create pipeline answered %d", status)
	rig.pipelineID = out.ID
	return rig
}

// undoRow is what the database holds of one undo.
type undoRow struct {
	State   string
	Planned int
	JobRuns int
	Timers  int
}

func (r *undoRig) read(ctx context.Context, t *testing.T, runID string) undoRow {
	t.Helper()
	var row undoRow
	require.NoError(t, r.s.DB.QueryRow(ctx, `
		SELECT COALESCE(undo_state, ''),
		       (SELECT count(*) FROM compensation_runs c WHERE c.pipeline_run_id = w.id),
		       (SELECT count(*) FROM runs r WHERE r.metadata->>'`+domain.RunMetadataCompensationPipelineRunID+`' = w.id::text),
		       (SELECT count(*) FROM timers m WHERE m.kind = 'undo' AND m.subject_id = w.id::text)
		FROM pipeline_runs w WHERE w.id = $1`, runID).Scan(&row.State, &row.Planned, &row.JobRuns, &row.Timers))
	return row
}

// waitEnded waits for the end of the undo and checks what holds for every one of them: the run stays as
// it failed, each step has one undo job run that completed, and each was undone after the steps that ran
// after it.
func (r *undoRig) waitEnded(ctx context.Context, t *testing.T, runID string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var ended bool
		err := r.s.DB.QueryRow(ctx, `SELECT COALESCE(undo_state IN ('done', 'failed'), false) FROM pipeline_runs WHERE id = $1`, runID).Scan(&ended)
		return err == nil && ended
	}, 90*time.Second, 100*time.Millisecond, "the undo never ended")

	assert.Equal(t, undoRow{State: string(domain.UndoDone), Planned: len(undoRefs), JobRuns: len(undoRefs)}, r.read(ctx, t, runID))
	var status string
	require.NoError(t, r.s.DB.QueryRow(ctx, `SELECT status FROM pipeline_runs WHERE id = $1`, runID).Scan(&status))
	assert.Equal(t, string(domain.WfStatusFailed), status)

	var previous Call
	for _, ref := range slices.Backward(undoRefs) {
		calls := r.undo[ref].Calls()
		require.NotEmpty(t, calls, ref)
		assert.Len(t, slices.Compact(sortedKeys(calls)), 1, "step %s is undone by one run", ref)
		assert.True(t, calls[0].At.After(previous.AnsweredAt), "the undo of %s starts after the one before it ended", ref)
		previous = calls[len(calls)-1]
	}
}

func sortedKeys(calls []Call) []string {
	keys := make([]string, len(calls))
	for i := range calls {
		keys[i] = calls[i].Key + " " + calls[i].IdempotencyKey
	}
	slices.Sort(keys)
	return keys
}

func TestUndoKills(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	s, e1, e2 := startTwoWorkers(t)

	for _, tc := range []struct {
		name  string
		slug  string
		point crashpoint.Point
		// left is what the kill leaves: the firing is undone whole, so its timer is still there.
		left undoRow
	}{
		{"its plan saved", "undo-planned", crashpoint.PipelineUndoPlanned, undoRow{State: "running", Timers: 1}},
		{"the first undo job made", "undo-started", crashpoint.PipelineUndoStepsStarted, undoRow{State: "running", Timers: 1}},
		{"its end recorded", "undo-ended", crashpoint.PipelineUndoEnded, undoRow{State: "running", Planned: 3, JobRuns: 3, Timers: 1}},
	} {
		t.Run("PIPE-164 an undo killed with "+tc.name+" undoes each step once", func(t *testing.T) {
			rig := newUndoRig(ctx, t, s, tc.slug)
			for _, p := range []*Process{e1, e2} {
				if p.Running() {
					require.NoError(t, p.Kill())
					require.NoError(t, waitExit(ctx, p))
				}
			}
			startArmed(ctx, t, e1, tc.point)
			runID, err := s.TriggerPipeline(ctx, rig.pipelineID, rig.pipelineID)
			require.NoError(t, err)
			require.NoError(t, waitExit(ctx, e1))
			require.Equal(t, 1, e1.CrashpointHits()[tc.point])
			assert.Equal(t, tc.left, rig.read(ctx, t, runID))

			require.NoError(t, e2.Start(ctx))
			rig.waitEnded(ctx, t, runID)
			for ref, endpoint := range rig.undo {
				assert.Len(t, endpoint.Calls(), 1, "calls of the undo of %s", ref)
			}
		})
	}

	t.Run("PIPE-164 an engine killed in undo step 2 of 3 runs it again with its key, and not step 3", func(t *testing.T) {
		rig := newUndoRig(ctx, t, s, "undo-mid-step")
		rig.undo["two"].Hold()
		ensureRunning(ctx, t, e1, e2)
		runID, err := s.TriggerPipeline(ctx, rig.pipelineID, rig.pipelineID)
		require.NoError(t, err)
		_, err = rig.undo["two"].WaitCalls(ctx, 1)
		require.NoError(t, err)

		require.NoError(t, KillAll(ctx, []*Process{e1, e2}))
		assert.Empty(t, rig.undo["one"].Calls(), "step 1 waits for step 2")
		rig.undo["two"].Release()
		ensureRunning(ctx, t, e1, e2)

		rig.waitEnded(ctx, t, runID)
		assert.Len(t, rig.undo["three"].Calls(), 1)
		assert.Len(t, rig.undo["two"].Calls(), 2)
		assert.Len(t, rig.undo["one"].Calls(), 1)
	})
}

// TestPipelineStepRetryKilledBeforeDue kills every engine between the failed attempt of a pipeline step
// and the retry its step settings ask for.
func TestPipelineStepRetryKilledBeforeDue(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	s, e1, e2 := startTwoWorkers(t)

	t.Run("PIPE-101 a step retry whose engine is killed while it waits happens once, when it is due", func(t *testing.T) {
		const delay = 20 * time.Second
		ep := s.NewEndpoint(EndpointConfig{FailAttempts: 1})
		job, err := s.CreateJobWith(ctx, JobSpec{Name: "step-retry"}, JobOptions{
			EndpointURL: ep.URL(),
			Fields:      map[string]any{"retry_policy": map[string]any{"jitter_pct": 0}},
		})
		require.NoError(t, err)
		pipelineID := shapePipeline(ctx, t, s, "step-retry", []map[string]any{{
			"step_ref": "work", "step_type": string(domain.PipelineStepTypeJob), "job_id": job,
			"retry_backoff": "fixed", "retry_initial_delay_secs": int(delay.Seconds()),
		}})
		runID, err := s.TriggerPipeline(ctx, pipelineID, "step-retry")
		require.NoError(t, err)
		calls, err := ep.WaitCalls(ctx, 1)
		require.NoError(t, err)
		jobRunID := calls[0].Key
		require.Eventually(t, func() bool {
			var waiting bool
			err := s.DB.QueryRow(ctx, `SELECT next_retry_at IS NOT NULL FROM runs WHERE id = $1`, jobRunID).Scan(&waiting)
			return err == nil && waiting
		}, time.Minute, 50*time.Millisecond, "the step never got a retry time")

		require.NoError(t, KillAll(ctx, []*Process{e1, e2}))
		scheduled := readRetryTimer(ctx, t, s, jobRunID)
		assert.InDelta(t, delay.Seconds(), scheduled.DueInSecs, 10, "the delay is the step's")
		ensureRunning(ctx, t, e1, e2)

		_, err = s.WaitPipeline(ctx, runID, pipelineIs(domain.WfStatusCompleted))
		require.NoError(t, err)
		calls = ep.Calls()
		require.Len(t, calls, 2, "the retry happens once")
		assert.Equal(t, jobRunID, calls[1].Key)
		assert.Equal(t, calls[0].IdempotencyKey, calls[1].IdempotencyKey)
		assert.False(t, calls[1].At.Before(scheduled.DueAt.Add(-time.Second)), "the retry ran before it was due")
		assert.Less(t, calls[1].At.Sub(scheduled.DueAt), 15*time.Second)
	})
}
