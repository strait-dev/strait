//go:build integration

package runs_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

func TestControls_CancelOfEachKind(t *testing.T) {
	for _, c := range kindCases() {
		t.Run(string(c.kind), func(t *testing.T) {
			e := newControlsEnv(t)
			run := c.make(e, t)
			by := runs.Request{Reason: " not needed "}

			out, err := e.controls.Cancel(t.Context(), e.scope, run, by)
			require.NoError(t, err)
			assert.Equal(t, c.kind, out.Kind)
			assert.True(t, out.Changed)
			assert.Equal(t, c.live, out.From)
			assert.Equal(t, 1, e.count(t, `SELECT count(*) FROM runs WHERE id = $1 AND state = 'canceled' AND error = 'not needed'`, run))

			again, err := e.controls.Cancel(t.Context(), e.scope, run, by)
			require.NoError(t, err, "a canceled run stays as it is")
			assert.False(t, again.Changed)
			assert.Equal(t, domain.RunStateCanceled, again.From)

			other := c.make(e, t)
			e.end(t, c.kind, other, domain.RunStateCompleted)
			_, err = e.controls.Cancel(t.Context(), e.scope, other, by)
			assertRefusedIn(t, err, domain.RunStateCompleted)
			assert.Equal(t, domain.RunStateCompleted, e.state(t, other))
		})
	}
}

func TestControls_ARepeatedCancelEndsWhatWasLeftBelow(t *testing.T) {
	for _, c := range kindCases() {
		t.Run(string(c.kind), func(t *testing.T) {
			e := newControlsEnv(t)
			run := c.make(e, t)
			_, err := e.controls.Cancel(t.Context(), e.scope, run, runs.Request{})
			require.NoError(t, err)
			parent := run
			if c.kind == domain.RunKindPipeline {
				parent = e.stepJobRun(t, run)
			}
			left := e.jobRun(t, "")
			e.exec(t, `UPDATE runs SET parent_run_id = $2 WHERE id = $1`, left, parent)

			out, err := e.controls.Cancel(t.Context(), e.scope, run, runs.Request{})
			require.NoError(t, err)
			assert.False(t, out.Changed)
			assert.EqualValues(t, 1, out.Below)
			assert.Equal(t, domain.RunStateCanceled, e.state(t, left))
		})
	}
}

func TestControls_PauseAndResumeOfEachKind(t *testing.T) {
	for _, c := range kindCases() {
		t.Run(string(c.kind), func(t *testing.T) {
			e := newControlsEnv(t)
			run := c.make(e, t)
			_, err := e.controls.Resume(t.Context(), e.scope, run, runs.Request{})
			assertRefusedIn(t, err, c.live)
			if c.kind == domain.RunKindJob {
				_, err = e.controls.Pause(t.Context(), e.scope, run, runs.Request{})
				assertRefusedIn(t, err, domain.RunStateQueued)
				e.start(t, c.kind, run)
			}

			out, err := e.controls.Pause(t.Context(), e.scope, run, runs.Request{})
			require.NoError(t, err)
			assert.True(t, out.Changed)
			assert.Equal(t, domain.RunStatePaused, e.state(t, run))
			again, err := e.controls.Pause(t.Context(), e.scope, run, runs.Request{})
			require.NoError(t, err)
			assert.False(t, again.Changed, "a paused run stays as it is")

			out, err = e.controls.Resume(t.Context(), e.scope, run, runs.Request{})
			require.NoError(t, err)
			assert.Equal(t, domain.RunStatePaused, out.From)
			assert.Equal(t, c.live, out.To)
			assert.Equal(t, c.live, e.state(t, run))

			_, err = e.controls.Cancel(t.Context(), e.scope, run, runs.Request{})
			require.NoError(t, err)
			_, err = e.controls.Pause(t.Context(), e.scope, run, runs.Request{})
			assertRefusedIn(t, err, domain.RunStateCanceled)
		})
	}

	t.Run("a running workflow run pauses when its call ends", func(t *testing.T) {
		e := newControlsEnv(t)
		run := e.workflowRun(t)
		e.start(t, domain.RunKindWorkflow, run)
		out, err := e.controls.Pause(t.Context(), e.scope, run, runs.Request{})
		require.NoError(t, err)
		assert.True(t, out.PauseRequested)
		assert.Equal(t, domain.RunStateRunning, out.To)
		assert.Equal(t, domain.RunStateRunning, e.state(t, run))
	})
}

func TestControls_ReplayOfEachKind(t *testing.T) {
	for _, c := range kindCases() {
		t.Run(string(c.kind), func(t *testing.T) {
			e := newControlsEnv(t)
			run := c.make(e, t)
			_, err := e.controls.Replay(t.Context(), e.scope, run, fromStart())
			assertRefusedIn(t, err, c.live)
			assert.Zero(t, e.replaysOf(t, run), "a live run is not run again")

			for _, status := range []domain.RunStateName{domain.RunStateCompleted, domain.RunStateFailed, domain.RunStateTimedOut} {
				original := c.make(e, t)
				e.end(t, c.kind, original, status)
				made, err := e.controls.Replay(t.Context(), e.scope, original, fromStart())
				require.NoError(t, err)
				assert.Equal(t, original, made.OriginalID)
				assert.NotEqual(t, original, made.RunID)
				assert.Equal(t, 1, e.replaysOf(t, original))
				assert.Equal(t, status, e.state(t, original), "the old run never changes")
				assert.Equal(t, c.live, e.state(t, made.RunID))
				if c.kind == domain.RunKindPipeline {
					continue
				}
				for _, req := range []runs.ReplayRequest{{From: runs.ReplayFromUnfinished}, {From: runs.ReplayFromStep, Step: "first"}} {
					_, err := e.controls.Replay(t.Context(), e.scope, original, req)
					require.ErrorIs(t, err, runs.ErrNotSupportedByKind)
				}
				assert.Equal(t, 1, e.replaysOf(t, original))
			}
		})
	}
}

func TestControls_ADeadLetterIsReplayedOnce(t *testing.T) {
	for _, c := range kindCases() {
		if c.kind == domain.RunKindPipeline {
			continue // A pipeline run never ends as a dead letter.
		}
		t.Run(string(c.kind), func(t *testing.T) {
			e := newControlsEnv(t)
			run := c.make(e, t)
			e.end(t, c.kind, run, domain.RunStateDeadLetter)
			first, err := e.controls.Replay(t.Context(), e.scope, run, fromStart())
			require.NoError(t, err)

			// The refusal comes before the limits, so it is the same when the project has no place left.
			e.limitQueuedRuns(t, 1)
			_, err = e.controls.Replay(t.Context(), e.scope, run, fromStart())
			assertReplayedBy(t, err, first.RunID)
			bulk, err := e.controls.ReplayAll(t.Context(), e.scope, []string{run}, fromStart())
			require.NoError(t, err)
			assertReplayedBy(t, bulk[0].Err, first.RunID)
			assert.Equal(t, 1, e.replaysOf(t, run))

			// Of two at once, one makes the run and the other hears which one it is.
			e.limitQueuedRuns(t, 100)
			twice := c.make(e, t)
			e.end(t, c.kind, twice, domain.RunStateDeadLetter)
			made, errs := make([]runs.Replay, 2), make([]error, 2)
			group := tasks.New(t)
			for i := range made {
				group.Go(func() { made[i], errs[i] = e.controls.Replay(t.Context(), e.scope, twice, fromStart()) })
			}
			group.Wait()
			if errs[0] != nil {
				slices.Reverse(made)
				slices.Reverse(errs)
			}
			require.NoError(t, errs[0])
			assertReplayedBy(t, errs[1], made[0].RunID)
			assert.Equal(t, 1, e.replaysOf(t, twice))
		})
	}
}

func TestControls_APipelineRunIsReplayedFromEachStart(t *testing.T) {
	for _, c := range []struct {
		name  string
		req   runs.ReplayRequest
		first domain.StepRunStatus
		err   error
	}{
		{"start runs the completed step again", fromStart(), domain.StepRunning, nil},
		{"unfinished keeps it", runs.ReplayRequest{From: runs.ReplayFromUnfinished}, domain.StepCompleted, nil},
		{"the second step keeps it", runs.ReplayRequest{From: runs.ReplayFromStep, Step: "second"}, domain.StepCompleted, nil},
		{"the first step runs both again", runs.ReplayRequest{From: runs.ReplayFromStep, Step: "first"}, domain.StepRunning, nil},
		{"a step the run does not have", runs.ReplayRequest{From: runs.ReplayFromStep, Step: "none"}, "", store.ErrPipelineStepRunNotFound},
		{"a job version", runs.ReplayRequest{From: runs.ReplayFromStart, Version: 2}, "", runs.ErrNotSupportedByKind},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newControlsEnv(t)
			run := e.pipelineRun(t)
			e.exec(t, `UPDATE pipeline_step_runs SET status = 'completed', output = '{"ok":true}', started_at = now(),
				finished_at = now() WHERE pipeline_run_id = $1 AND step_ref = 'first'`, run)
			e.end(t, domain.RunKindPipeline, run, domain.RunStateTimedOut)

			made, err := e.controls.Replay(t.Context(), e.scope, run, c.req)
			if c.err != nil {
				require.ErrorIs(t, err, c.err)
				assert.Zero(t, e.replaysOf(t, run))
				return
			}
			require.NoError(t, err)
			step, err := e.store.GetStepRunByPipelineRunAndRefScoped(t.Context(), e.scope, made.RunID, "first")
			require.NoError(t, err)
			assert.Equal(t, c.first, step.Status)
		})
	}
}

func TestControls_AWorkflowRunIsReplayed(t *testing.T) {
	t.Run("with its input, tags and priority", func(t *testing.T) {
		e := newControlsEnv(t)
		run := e.workflowRun(t)
		e.end(t, domain.RunKindWorkflow, run, domain.RunStateCompleted)
		made, err := e.controls.Replay(t.Context(), e.scope, run, fromStart())
		require.NoError(t, err)
		assert.Equal(t, 1, e.count(t, `SELECT count(*) FROM runs n JOIN runs o ON o.id = n.replay_of_run_id
			WHERE n.id = $1 AND n.kind = 'workflow' AND n.payload::text = o.payload::text AND n.tags = o.tags
			  AND n.priority = o.priority AND n.definition_id = o.definition_id AND n.triggered_by = 'replay'`, made.RunID))
	})

	for _, ended := range []domain.RunStateName{domain.RunStateCompleted, domain.RunStateDeadLetter} {
		t.Run("RUNS-346 and names who asked, with the metadata of the request, from "+string(ended), func(t *testing.T) {
			e := newControlsEnv(t)
			run := e.workflowRun(t)
			e.end(t, domain.RunKindWorkflow, run, ended)
			req := fromStart()
			req.CreatedBy, req.Metadata = "user-7", map[string]string{"request_id": "req-1"}
			made, err := e.controls.Replay(t.Context(), e.scope, run, req)
			require.NoError(t, err)
			assert.Equal(t, 1, e.count(t, `SELECT count(*) FROM runs
				WHERE id = $1 AND created_by = 'user-7' AND metadata->>'request_id' = 'req-1'`, made.RunID))
		})
	}

	t.Run("but not a cleanup run, nor one of a disabled workflow", func(t *testing.T) {
		e := newControlsEnv(t)
		cleanup, run := e.workflowRun(t), e.workflowRun(t)
		e.exec(t, `UPDATE runs SET triggered_by = 'cleanup' WHERE id = $1`, cleanup)
		e.end(t, domain.RunKindWorkflow, cleanup, domain.RunStateDeadLetter)
		_, err := e.controls.Replay(t.Context(), e.scope, cleanup, fromStart())
		require.ErrorIs(t, err, runs.ErrNotSupportedByKind)

		e.end(t, domain.RunKindWorkflow, run, domain.RunStateCompleted)
		e.exec(t, `UPDATE workflows SET enabled = false WHERE project_id = $1`, e.project)
		_, err = e.controls.Replay(t.Context(), e.scope, run, fromStart())
		require.ErrorIs(t, err, runs.ErrReplayTargetDisabled)
	})
}

func TestControls_AJobRunReplayIsRefused(t *testing.T) {
	for _, c := range []struct {
		name  string
		req   runs.ReplayRequest
		setup string
		err   error
	}{
		{"on a version the job does not have", runs.ReplayRequest{From: runs.ReplayFromStart, Version: 99}, "", store.ErrJobVersionNotFound},
		{"on a checkpoint the run does not have", runs.ReplayRequest{From: runs.ReplayFromStart, Checkpoint: 9}, "", store.ErrCheckpointNotFound},
		{"of a disabled job", fromStart(), `UPDATE jobs SET enabled = false WHERE id = $1`, runs.ErrReplayTargetDisabled},
		{"of a job in an archived environment", fromStart(), `
			WITH env AS (INSERT INTO environments (id, project_id, name, slug, archived_at)
				SELECT gen_random_uuid(), project_id, 'old', 'old', now() FROM jobs WHERE id = $1 RETURNING id)
			UPDATE jobs SET environment_id = (SELECT id FROM env) WHERE id = $1`, domain.ErrEnvironmentArchived},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newControlsEnv(t)
			run := e.jobRun(t, "")
			e.end(t, domain.RunKindJob, run, domain.RunStateCompleted)
			if c.setup != "" {
				e.exec(t, c.setup, e.ofJob.ID)
			}
			_, err := e.controls.Replay(t.Context(), e.scope, run, c.req)
			require.ErrorIs(t, err, c.err)
			assert.Zero(t, e.replaysOf(t, run))
		})
	}
}

func TestControls_AJobRunIsReplayedOnAnotherVersionOrCheckpoint(t *testing.T) {
	e := newControlsEnv(t)
	run := e.jobRun(t, "")
	checkpoint := &domain.RunCheckpoint{RunID: run, Source: "sdk", State: json.RawMessage(`{"done": 4}`)}
	require.NoError(t, e.store.CreateRunCheckpoint(t.Context(), checkpoint))
	e.end(t, domain.RunKindJob, run, domain.RunStateFailed)
	job, err := e.store.GetJobScoped(t.Context(), e.scope, e.ofJob.ID)
	require.NoError(t, err)
	was := job.Version
	for range 2 {
		job.TimeoutSecs += 10
		require.NoError(t, e.store.UpdateJob(t.Context(), e.scope, job))
	}
	replay := func(t *testing.T, req runs.ReplayRequest) (version int, payload string) {
		t.Helper()
		made, err := e.controls.Replay(t.Context(), e.scope, run, req)
		require.NoError(t, err)
		again, err := e.store.GetRun(t.Context(), made.RunID)
		require.NoError(t, err)
		return again.JobVersion, string(again.Payload)
	}

	version, _ := replay(t, fromStart())
	assert.Equal(t, was, version, "the version the run had")
	version, _ = replay(t, runs.ReplayRequest{From: runs.ReplayFromStart, Version: was + 1})
	assert.Equal(t, was+1, version)
	_, payload := replay(t, runs.ReplayRequest{From: runs.ReplayFromStart, Checkpoint: checkpoint.Sequence})
	assert.JSONEq(t, `{"done": 4}`, payload)

	e.mayRunVersion = errors.New("another endpoint")
	_, err = e.controls.Replay(t.Context(), e.scope, run, runs.ReplayRequest{From: runs.ReplayFromStart, Version: was + 1})
	require.ErrorIs(t, err, e.mayRunVersion)
}

// A run keeps its environment when its job moves, so a caller of that environment can see the run and not the job.
func TestControls_TheJobOfTheRunIsInAnotherEnvironment(t *testing.T) {
	e := newControlsEnv(t)
	ended, paused := e.jobRun(t, ""), e.jobRun(t, "")
	e.end(t, domain.RunKindJob, ended, domain.RunStateCompleted)
	e.start(t, domain.RunKindJob, paused)
	here := uuid.NewString()
	e.exec(t, `INSERT INTO environments (id, project_id, name, slug) VALUES ($1, $2, 'here', 'here')`, here, e.project)
	e.exec(t, `UPDATE runs SET environment_id = $1 WHERE project_id = $2`, here, e.project)
	scope, err := store.NewScope(e.project, here)
	require.NoError(t, err)
	_, err = e.controls.Pause(t.Context(), scope, paused, runs.Request{})
	require.NoError(t, err)

	_, err = e.controls.Replay(t.Context(), scope, ended, fromStart())
	require.ErrorIs(t, err, runs.ErrRunTargetOutOfReach)
	_, err = e.controls.Resume(t.Context(), scope, paused, runs.Request{})
	require.ErrorIs(t, err, runs.ErrRunTargetOutOfReach)
	assert.Equal(t, domain.RunStatePaused, e.state(t, paused))
	_, err = e.controls.Replay(t.Context(), e.scope, ended, fromStart())
	require.NoError(t, err, "a caller of the whole project reaches both")
}

func TestControls_ReplaysPassTheRunQuota(t *testing.T) {
	e := newControlsEnv(t)
	job, workflow := e.jobRun(t, ""), e.workflowRun(t)
	e.end(t, domain.RunKindJob, job, domain.RunStateCompleted)
	e.end(t, domain.RunKindWorkflow, workflow, domain.RunStateCompleted)
	e.limitQueuedRuns(t, 1)

	answers, err := e.controls.ReplayAll(t.Context(), e.scope, []string{workflow, job}, fromStart())
	require.NoError(t, err)
	refused := lo.Filter(answers, func(a runs.BulkReplay, _ int) bool { return a.Err != nil })
	require.Len(t, refused, 1, "the first replay takes the one place")
	require.ErrorIs(t, refused[0].Err, runs.ErrQueuedRunLimit)
	assert.Zero(t, e.replaysOf(t, refused[0].OriginalID))
	assert.Equal(t, 1, e.count(t, `SELECT count(*) FROM runs WHERE project_id = $1 AND state = 'queued'`, e.project))
}

func TestControls_FindOnlyWhatTheCallerReaches(t *testing.T) {
	e := newControlsEnv(t)
	foreign, err := store.NewProjectScope(testutil.ID("controls-foreign"))
	require.NoError(t, err)
	for _, c := range kindCases() {
		run := c.make(e, t)
		_, err := e.controls.Cancel(t.Context(), foreign, run, runs.Request{})
		require.ErrorIs(t, err, runs.ErrRunNotFound, "another project, %s", c.kind)
		assert.Equal(t, c.live, e.state(t, run))
	}

	environment, err := store.NewScope(e.project, uuid.NewString())
	require.NoError(t, err)
	pipelineRun := e.pipelineRun(t)
	_, err = e.controls.Cancel(t.Context(), environment, pipelineRun, runs.Request{})
	require.ErrorIs(t, err, runs.ErrRunNotFound, "a pipeline run the environment does not reach")
	e.reaches = true
	_, err = e.controls.Cancel(t.Context(), environment, pipelineRun, runs.Request{})
	require.NoError(t, err)

	dead := e.jobRun(t, "")
	e.end(t, domain.RunKindJob, dead, domain.RunStateDeadLetter)
	e.exec(t, `UPDATE runs SET visible_until = now() - interval '1 minute' WHERE id = $1`, dead)
	_, err = e.controls.Replay(t.Context(), e.scope, dead, fromStart())
	require.ErrorIs(t, err, runs.ErrRunNotFound, "a hidden dead letter")
	assert.Zero(t, e.replaysOf(t, dead))
}

func TestControls_BulkCancelOverKinds(t *testing.T) {
	e := newControlsEnv(t)
	job, pipelineRun, workflow := e.jobRun(t, ""), e.pipelineRun(t), e.workflowRun(t)
	done, missing := e.jobRun(t, ""), uuid.NewString()
	e.end(t, domain.RunKindJob, done, domain.RunStateCompleted)

	answers, err := e.controls.CancelAll(t.Context(), e.scope, []string{workflow, missing, job, done, pipelineRun, job}, runs.Request{})
	require.NoError(t, err)
	require.Len(t, answers, 6)
	for _, i := range []int{0, 2, 4, 5} {
		require.NoError(t, answers[i].Err)
		assert.True(t, answers[i].Changed)
		assert.Equal(t, domain.RunStateCanceled, e.state(t, answers[i].RunID))
	}
	require.ErrorIs(t, answers[1].Err, runs.ErrRunNotFound)
	assert.Equal(t, missing, answers[1].RunID)
	assertRefusedIn(t, answers[3].Err, domain.RunStateCompleted)
	assert.Zero(t, e.count(t, `SELECT count(*) FROM pipeline_step_runs WHERE pipeline_run_id = $1 AND status <> 'canceled'`, pipelineRun))
	assert.Zero(t, e.count(t, `SELECT count(*) FROM runs WHERE project_id = $1 AND state NOT IN ('canceled', 'completed')`, e.project))

	left := e.jobRun(t, "")
	e.exec(t, `UPDATE runs SET parent_run_id = $2 WHERE id = $1`, left, job)
	again, err := e.controls.CancelAll(t.Context(), e.scope, []string{job, pipelineRun, workflow, done}, runs.Request{})
	require.NoError(t, err)
	for _, answer := range again[:3] {
		require.NoError(t, answer.Err, "a canceled run stays as it is")
		assert.False(t, answer.Changed)
		assert.Equal(t, domain.RunStateCanceled, answer.To)
	}
	assert.EqualValues(t, 1, again[0].Below)
	assert.Equal(t, domain.RunStateCanceled, e.state(t, left))
	assertRefusedIn(t, again[3].Err, domain.RunStateCompleted)
}

// foreignRun queues a run of another project below parent.
func (e *controlsEnv) foreignRun(t *testing.T, parent string) string {
	t.Helper()
	return testutil.MustEnqueueRun(t, t.Context(), e.queue, e.job(t, "controls-elsewhere"), &testutil.RunOpts{ParentRunID: &parent}).ID
}

func TestControls_AWorkflowCancelReleasesWhatWaitsForTheRunsBelow(t *testing.T) {
	for _, bulk := range []bool{false, true} {
		t.Run(lo.Ternary(bulk, "in bulk", "alone"), func(t *testing.T) {
			e := newControlsEnv(t)
			workflow := e.workflowRun(t)
			own, foreign := e.jobRun(t, workflow), e.foreignRun(t, workflow)
			job := testutil.MustCreateJob(t, t.Context(), e.store, &testutil.JobOpts{ProjectID: &e.project})
			require.NoError(t, e.store.CreateJobDependency(t.Context(),
				&domain.JobDependency{JobID: job.ID, DependsOnJobID: e.ofJob.ID, Condition: "any"}))
			state := domain.RunStateWaiting
			waiting := testutil.BuildRun(job, &testutil.RunOpts{Status: &state})
			require.NoError(t, e.store.CreateRun(t.Context(), waiting))

			if bulk {
				answers, err := e.controls.CancelAll(t.Context(), e.scope, []string{workflow}, runs.Request{})
				require.NoError(t, err)
				require.NoError(t, answers[0].Err)
			} else {
				out, err := e.controls.Cancel(t.Context(), e.scope, workflow, runs.Request{})
				require.NoError(t, err)
				assert.EqualValues(t, 2, out.Below)
			}
			assert.Equal(t, domain.RunStateCanceled, e.state(t, own))
			assert.Equal(t, domain.RunStateCanceled, e.state(t, foreign))
			assert.Equal(t, domain.RunStateQueued, e.state(t, waiting.ID))
		})
	}
}

func TestControls_BulkReplayOverKinds(t *testing.T) {
	e := newControlsEnv(t)
	job, pipelineRun, workflow, live := e.jobRun(t, ""), e.pipelineRun(t), e.workflowRun(t), e.jobRun(t, "")
	e.end(t, domain.RunKindJob, job, domain.RunStateDeadLetter)
	e.end(t, domain.RunKindPipeline, pipelineRun, domain.RunStateTimedOut)
	e.end(t, domain.RunKindWorkflow, workflow, domain.RunStateDeadLetter)
	ids := []string{workflow, live, job, pipelineRun}

	answers, err := e.controls.ReplayAll(t.Context(), e.scope, ids, runs.ReplayRequest{From: runs.ReplayFromUnfinished})
	require.NoError(t, err)
	require.ErrorIs(t, answers[0].Err, runs.ErrNotSupportedByKind)
	assertRefusedIn(t, answers[1].Err, domain.RunStateQueued)
	require.ErrorIs(t, answers[2].Err, runs.ErrNotSupportedByKind)
	require.NoError(t, answers[3].Err, "a run that is refused does not hold the others back")

	answers, err = e.controls.ReplayAll(t.Context(), e.scope, ids, fromStart())
	require.NoError(t, err)
	for _, i := range []int{0, 2, 3} {
		require.NoError(t, answers[i].Err)
		assert.Equal(t, ids[i], answers[i].OriginalID)
	}
	assert.Equal(t, 1, e.replaysOf(t, job))
	assert.Equal(t, 1, e.replaysOf(t, workflow))
	assert.Equal(t, 2, e.replaysOf(t, pipelineRun))
}

// inRequest calls do in a transaction of its own, as a route does, so a deadlock in it is not tried again.
func (e *controlsEnv) inRequest(ctx context.Context, do func(context.Context) error) error {
	tx, err := e.db.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := do(store.ContextWithTx(ctx, tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

const (
	rowOfRun     = `SELECT count(*) FROM (SELECT 1 FROM runs WHERE id = $1 FOR NO KEY UPDATE NOWAIT) held`
	limitLockKey = `hashtextextended('pipeline-run-limit:' || (SELECT definition_id FROM runs WHERE id = $1), 0)`
)

// While another transaction holds one lock of a bulk request, the request waits for it and has taken none of the
// locks that come later in the order of specs/bulk-kinds.
func TestConform_BulkKindsTakeTheirLocksInOneOrder(t *testing.T) {
	type env struct {
		*controlsEnv

		low, high, dead, workflow string
		// flows are two workflow runs, and below are the runs of another project below them: that of the second
		// workflow run first.
		flows, below []string
	}
	cancelFlows := func(e env, t *testing.T) error {
		t.Helper()
		_, err := e.controls.CancelAll(t.Context(), e.scope, e.flows, runs.Request{})
		return err
	}
	cancel := func(e env, t *testing.T) error {
		t.Helper()
		_, err := e.controls.CancelAll(t.Context(), e.scope, []string{e.workflow, e.high, e.stepJobRun(t, e.low)}, runs.Request{})
		return err
	}
	replay := func(e env, t *testing.T) error {
		t.Helper()
		answers, err := e.controls.ReplayAll(t.Context(), e.scope, []string{e.dead, e.high}, fromStart())
		for _, answer := range answers {
			err = errors.Join(err, answer.Err)
		}
		return err
	}
	for _, c := range []struct {
		name    string
		replays bool
		quota   bool
		request func(env, *testing.T) error
		hold    func(env, context.Context, pgx.Tx) error
		// free are the runs whose rows the request has not locked yet.
		free func(env, *testing.T) []string
		// limitFree says that it has not locked the run limit of the pipeline either.
		limitFree bool
	}{
		{
			name: "cancel: the pipeline run of a named job run, before a later pipeline run and every other run", request: cancel,
			hold: func(e env, ctx context.Context, tx pgx.Tx) error { _, err := tx.Exec(ctx, rowOfRun, e.low); return err },
			free: func(e env, t *testing.T) []string {
				t.Helper()
				return []string{e.high, e.stepJobRun(t, e.high), e.stepJobRun(t, e.low), e.workflow}
			},
		},
		{
			name: "cancel: a run of another project below a workflow run, in one order with the others", request: cancelFlows,
			hold: func(e env, ctx context.Context, tx pgx.Tx) error {
				_, err := tx.Exec(ctx, rowOfRun, e.below[0])
				return err
			},
			free: func(e env, _ *testing.T) []string { return e.below[1:] },
		},
		{
			name: "replay: the admission lock, before the runs", replays: true, quota: true, request: replay,
			hold: func(e env, ctx context.Context, tx pgx.Tx) error {
				return store.LockProjectAdmission(ctx, tx, e.project)
			},
			free: func(e env, _ *testing.T) []string { return []string{e.high, e.dead} }, limitFree: true,
		},
		{
			name: "replay: the pipeline run, before the dead letter and the run limit", replays: true, request: replay,
			hold: func(e env, ctx context.Context, tx pgx.Tx) error {
				_, err := tx.Exec(ctx, rowOfRun, e.high)
				return err
			},
			free: func(e env, _ *testing.T) []string { return []string{e.dead} }, limitFree: true,
		},
		{
			name: "replay: the dead letter, before the run limit", replays: true, request: replay,
			hold: func(e env, ctx context.Context, tx pgx.Tx) error {
				_, err := tx.Exec(ctx, rowOfRun, e.dead)
				return err
			},
			free: func(env, *testing.T) []string { return nil }, limitFree: true,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := env{controlsEnv: newControlsEnv(t)}
			pipelineRuns := []string{e.pipelineRun(t), e.pipelineRun(t)}
			slices.Sort(pipelineRuns)
			e.low, e.high, e.dead, e.workflow = pipelineRuns[0], pipelineRuns[1], e.jobRun(t, ""), e.workflowRun(t)
			e.exec(t, `UPDATE pipelines SET max_concurrent_runs = 100 WHERE project_id = $1`, e.project)
			e.flows = []string{e.workflowRun(t), e.workflowRun(t)}
			slices.Sort(e.flows)
			e.below = []string{e.foreignRun(t, e.flows[0]), e.foreignRun(t, e.flows[0])}
			slices.Sort(e.below)
			e.exec(t, `UPDATE runs SET parent_run_id = $2 WHERE id = $1`, e.below[0], e.flows[1])
			if c.replays {
				e.end(t, domain.RunKindPipeline, e.high, domain.RunStateTimedOut)
				e.end(t, domain.RunKindJob, e.dead, domain.RunStateDeadLetter)
			}
			if c.quota {
				e.limitQueuedRuns(t, 100)
			}
			free := c.free(e, t)

			holder, err := e.db.Pool.Begin(t.Context())
			require.NoError(t, err)
			defer func() { _ = holder.Rollback(context.WithoutCancel(t.Context())) }()
			require.NoError(t, c.hold(e, t.Context(), holder))

			group := tasks.New(t)
			group.Go(func() { assert.NoError(t, c.request(e, t)) })
			require.Eventually(t, func() bool {
				return e.count(t, `SELECT count(*) FROM pg_stat_activity
					WHERE datname = current_database() AND wait_event_type = 'Lock'`) == 1
			}, 10*time.Second, 10*time.Millisecond)
			for _, run := range free {
				_, err := e.db.Pool.Exec(t.Context(), rowOfRun, run)
				assert.NoError(t, err, "the request holds run %s before its turn", run)
			}
			if c.limitFree {
				assert.Equal(t, 1, e.count(t, `SELECT pg_try_advisory_xact_lock(`+limitLockKey+`)::int`, e.high), "the run limit")
			}
			require.NoError(t, holder.Commit(t.Context()))
			group.Wait()
		})
	}
}

// Requests that name the same runs of several kinds, beside requests for one of them, all succeed. The order of their
// locks is the subject of TestConform_BulkKindsTakeTheirLocksInOneOrder.
func TestControls_BulkRequestsForTheSameRunsAtOnce(t *testing.T) {
	const rounds, pipelineRuns = 3, 3
	e := newControlsEnv(t)
	together := func(t *testing.T, ids []string, all, one func(context.Context, []string) error) {
		t.Helper()
		backward := slices.Clone(ids)
		slices.Reverse(backward)
		group := tasks.New(t)
		for _, named := range [][]string{ids, backward, ids[len(ids)/2:]} {
			group.Go(func() {
				assert.NoError(t, e.inRequest(t.Context(), func(ctx context.Context) error { return all(ctx, named) }))
			})
		}
		for _, id := range ids[:4] {
			group.Go(func() {
				assert.NoError(t, e.inRequest(t.Context(), func(ctx context.Context) error { return one(ctx, []string{id}) }))
			})
		}
		group.Wait()
	}

	for range rounds {
		var cancels, dead, ended []string
		for range pipelineRuns {
			run := e.pipelineRun(t)
			step := e.stepJobRun(t, run)
			cancels = append(cancels, step, e.workflowRun(t), run, e.jobRun(t, step))

			timedOut, letter := e.pipelineRun(t), e.jobRun(t, "")
			e.end(t, domain.RunKindPipeline, timedOut, domain.RunStateTimedOut)
			e.end(t, domain.RunKindJob, letter, domain.RunStateDeadLetter)
			dead, ended = append(dead, letter), append(ended, timedOut)
		}
		e.exec(t, `UPDATE pipelines SET max_concurrent_runs = 100 WHERE project_id = $1`, e.project)

		together(t, cancels, func(ctx context.Context, ids []string) error {
			_, err := e.controls.CancelAll(ctx, e.scope, ids, runs.Request{})
			return err
		}, func(ctx context.Context, ids []string) error {
			_, err := e.controls.Cancel(ctx, e.scope, ids[0], runs.Request{})
			return lo.Ternary(errors.Is(err, runs.ErrInvalidRunStatus), nil, err)
		})
		together(t, lo.Interleave(dead, ended), func(ctx context.Context, ids []string) error {
			_, err := e.controls.ReplayAll(ctx, e.scope, ids, fromStart())
			return err
		}, func(ctx context.Context, ids []string) error {
			_, err := e.controls.Replay(ctx, e.scope, ids[0], fromStart())
			return lo.Ternary(store.IsTxConflict(err), err, nil)
		})
		for _, run := range cancels {
			// A pipeline run whose step was canceled before it has failed.
			assert.True(t, e.state(t, run).IsTerminal())
		}
		for _, letter := range dead {
			assert.Equal(t, 1, e.replaysOf(t, letter), "a dead letter is replayed once")
		}
	}
}
