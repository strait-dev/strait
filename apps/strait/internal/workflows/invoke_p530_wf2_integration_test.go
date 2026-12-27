//go:build integration

package workflows_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

// Rows WFL-094 to WFL-098 of coverage/workflows.md: the server side of step.invoke at its opening and at the start
// of the child.

// runAt writes a workflow run that a call holds under claim 1, at the given invoke depth and run deadline.
func (s *selectDB) runAt(t *testing.T, depth int, deadline *time.Time) string {
	t.Helper()
	id := uuid.Must(uuid.NewV7()).String()
	_, err := s.pool.Exec(t.Context(), `
		WITH r AS (
			INSERT INTO runs (id, project_id, kind, definition_id, state, created_at, queued_at, attempt, started_at,
				ready_generation, lineage_depth, deadline_at)
			VALUES ($1, $2, 'workflow', $3, 'running', clock_timestamp(), now(), 1, now(), 1, $4, $5)
		)
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, heartbeat_at, lease_duration)
		VALUES ($1, $2, 1, 1, now(), interval '30 seconds')`, id, s.project, uuid.NewString(), depth, deadline)
	require.NoError(t, err)
	return id
}

func invokeStepOf(name string, target store.WorkflowInvokeTarget) store.WorkflowWaitStep {
	return store.WorkflowWaitStep{
		Key: domain.StepKey("", name, 0), Name: name, Type: string(domain.StepTypeInvoke),
		Waits: []store.WorkflowWaitSpec{{Kind: store.WorkflowWaitInvoke, Invoke: &target}},
	}
}

// invokeRefused opens an invoke that fails at its opening and returns the typed error of its row, after checking
// that no child run and no timer to start one exists.
func (s *selectDB) invokeRefused(t *testing.T, run string, target store.WorkflowInvokeTarget) string {
	t.Helper()
	saved := s.open(t, run, 0, invokeStepOf("child", target))
	require.Equal(t, store.StepStateFailed, saved.State, "the step fails at its opening")
	row := s.decisionOf(t, run, "child")
	assert.Equal(t, store.StepStateFailed, row.State)
	var message struct {
		Retry *bool `json:"retry"`
	}
	require.NoError(t, json.Unmarshal(row.Error, &message))
	require.NotNil(t, message.Retry)
	assert.False(t, *message.Retry, "the failure is not retried")
	var children int
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT count(*) FROM runs WHERE parent_run_id = $1`, run).Scan(&children))
	assert.Zero(t, children, "no child run")
	require.NoError(t, s.pool.QueryRow(t.Context(),
		`SELECT count(*) FROM workflow_run_waits WHERE run_id = $1 AND child_run_id IS NOT NULL`, run).Scan(&children))
	assert.Zero(t, children, "no child is fixed on a wait")
	require.NoError(t, s.pool.QueryRow(t.Context(), `
		SELECT count(*) FROM timers t JOIN workflow_run_waits w ON w.id::text = t.subject_id
		WHERE t.kind = $1 AND w.run_id = $2`, store.TimerWorkflowInvoke, run).Scan(&children))
	assert.Zero(t, children, "no timer starts a child")
	return errorType(t, row)
}

func TestInvoke_WFL094_AWorkflowThatInvokesItselfIsStoppedAtTheDepthLimit(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf094")
	target := store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: s.jobSlug}

	t.Run("at the limit the invoke opens", func(t *testing.T) {
		run := s.runAt(t, store.MaxWorkflowInvokeDepth-1, nil)
		saved := s.open(t, run, 0, invokeStepOf("child", target))
		assert.Equal(t, store.StepStateWaiting, saved.State, "a run at depth 9 may start a child at depth 10")
		assert.NotEmpty(t, saved.ChildRunID)
	})

	t.Run("over the limit the step fails with strait.depth_exceeded and no child starts", func(t *testing.T) {
		run := s.runAt(t, store.MaxWorkflowInvokeDepth, nil)
		assert.Equal(t, store.ErrorTypeDepthExceeded, s.invokeRefused(t, run, target))
	})

	t.Run("a workflow that invokes itself ends at the limit, one level at a time", func(t *testing.T) {
		// The target is the workflow of the run itself: every child is one level deeper, so the chain stops at the
		// first invoke over the limit and never goes on.
		workflow := uuid.NewString()
		_, err := s.pool.Exec(t.Context(), `INSERT INTO workflows (id, project_id, slug) VALUES ($1, $2, 'self')`, workflow, s.project)
		require.NoError(t, err)
		version := uuid.NewString()
		_, err = s.pool.Exec(t.Context(), `
			INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
				dispatch_mode, queue_name, protocol_version)
			VALUES ($1, $2, $3, 'v1', decode(repeat('ab', 32), 'hex'), 'self', 3, 'worker', 'default', '1.0')`,
			version, s.project, workflow)
		require.NoError(t, err)
		_, err = s.pool.Exec(t.Context(), `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, workflow, version)
		require.NoError(t, err)
		self := store.WorkflowInvokeTarget{Kind: store.InvokeWorkflow, Slug: "self"}
		depths := 0
		for depth := 0; ; depth++ {
			run := s.runAt(t, depth, nil)
			saved := s.open(t, run, 0, invokeStepOf("again", self))
			if saved.State == store.StepStateFailed {
				assert.Equal(t, store.ErrorTypeDepthExceeded, errorType(t, s.decisionOf(t, run, "again")))
				break
			}
			require.Less(t, depth, 2*store.MaxWorkflowInvokeDepth, "the chain never stops")
			depths++
		}
		assert.Equal(t, store.MaxWorkflowInvokeDepth, depths, "ten invokes open, the eleventh fails")
	})
}

func TestInvoke_WFL095_ATargetOfAnotherProjectFailsTheStepAndCreatesNoChild(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf095")
	other := uuid.NewString()
	require.NoError(t, s.q.CreateProject(t.Context(), &domain.Project{ID: other, OrgID: "org-other", Name: "other"}))
	id := uuid.Must(uuid.NewV7()).String()
	foreign := &domain.Job{
		ID: id, ProjectID: other, Name: "job-" + id, Slug: "foreign-" + id, PayloadSchema: json.RawMessage(`{"type":"object"}`),
		EndpointURL: "https://example.com/webhook", MaxAttempts: 3, TimeoutSecs: 300, Enabled: true,
	}
	require.NoError(t, s.q.CreateJob(t.Context(), foreign))

	crossRun := s.runAt(t, 0, nil)
	cross := s.invokeRefused(t, crossRun, store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: foreign.Slug})
	assert.Equal(t, store.ErrorTypeTargetNotFound, cross)

	// The answer is the same as for a target that does not exist, so a run learns nothing about other projects.
	missingRun := s.runAt(t, 0, nil)
	missing := s.invokeRefused(t, missingRun, store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: "nobody-has-this"})
	assert.Equal(t, cross, missing)

	var runs int
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT count(*) FROM runs WHERE project_id = $1`, other).Scan(&runs))
	assert.Zero(t, runs, "nothing is written in the other project")
}

func TestInvoke_WFL096_ATargetOrVersionThatDoesNotExistFailsTheStepForTheParentToCatch(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf096")
	tests := []struct {
		name   string
		target store.WorkflowInvokeTarget
	}{
		{"no job of that slug", store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: "no-such-job"}},
		{"a job version that does not exist", store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: s.jobSlug, Version: "99"}},
		{"a job version that is not a number", store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: s.jobSlug, Version: "latest"}},
		{"no workflow of that slug", store.WorkflowInvokeTarget{Kind: store.InvokeWorkflow, Slug: "no-such-workflow"}},
		{"a kind that is none", store.WorkflowInvokeTarget{Kind: "teleport", Slug: s.jobSlug}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			run := s.runAt(t, 0, nil)
			assert.Equal(t, store.ErrorTypeTargetNotFound, s.invokeRefused(t, run, tt.target),
				"a typed error the parent can catch, not retried")
			state, _ := s.runRow(t, run)
			assert.Equal(t, string(domain.RunStateRunning), state, "the run is not failed by it: the code decides")
		})
	}
}

func TestInvoke_WFL097_AChildThatCompletesAfterItsParentEndedKeepsItsResultAndChangesNothingElse(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf097")
	run := s.runAt(t, 0, nil)
	saved := s.open(t, run, 0, invokeStepOf("child", store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: s.jobSlug, Input: json.RawMessage(`{"n":1}`)}))
	require.Equal(t, store.StepStateWaiting, saved.State)
	s.waitOn(t, run)
	s.fire(t) // starts the child

	require.NoError(t, s.q.UpdateRunStatus(t.Context(), run, domain.RunStateWaiting, domain.RunStateTimedOut, map[string]any{
		"finished_at": time.Now(), "error": "run timeout",
	}))
	before := parentSnapshot(t, s, run)

	child := s.finishChild(t, run, domain.RunStateCompleted, `{"sent":3}`)
	s.fire(t)

	var state string
	var result []byte
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT state, result FROM runs WHERE id = $1`, child).Scan(&state, &result))
	assert.Equal(t, string(domain.RunStateCompleted), state)
	assert.JSONEq(t, `{"sent":3}`, string(result), "the result is stored on the child")
	assert.Equal(t, before, parentSnapshot(t, s, run), "the parent does not change")
}

// parentSnapshot is what the end of a child may not change of a parent that has ended: its run and its journal.
func parentSnapshot(t *testing.T, s *selectDB, run string) string {
	t.Helper()
	var snapshot string
	require.NoError(t, s.pool.QueryRow(t.Context(), `
		SELECT jsonb_build_object(
			'state', r.state, 'result', r.result, 'failure', r.failure_reason, 'error', r.error,
			'steps', COALESCE((SELECT jsonb_agg(jsonb_build_object('key', s.step_key, 'state', s.state, 'result', s.result)
				ORDER BY s.step_key) FROM workflow_run_steps s WHERE s.run_id = r.id), '[]'::jsonb))::text
		FROM runs r WHERE r.id = $1`, run).Scan(&snapshot))
	return snapshot
}

func TestInvoke_WFL098_TheChildDeadlineIsNeverLaterThanTheParents(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf098")
	tests := []struct {
		name     string
		parent   time.Duration
		own      time.Duration
		wantOwn  bool
		wantNone bool
	}{
		{"the invoke timeout is later than the parent deadline", 10 * time.Minute, time.Hour, false, false},
		{"the invoke timeout is earlier than the parent deadline", time.Hour, 10 * time.Minute, true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parentDeadline := time.Now().Add(tt.parent).Truncate(time.Millisecond)
			run := s.runAt(t, 0, &parentDeadline)
			target := store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: s.jobSlug, TimeoutMs: tt.own.Milliseconds()}
			saved := s.open(t, run, 0, invokeStepOf("child", target))
			require.Equal(t, store.StepStateWaiting, saved.State)
			var waitID string
			require.NoError(t, s.pool.QueryRow(t.Context(),
				`SELECT id::text FROM workflow_run_waits WHERE run_id = $1`, run).Scan(&waitID))

			var start store.WorkflowChildStart
			require.NoError(t, s.q.RunInTx(store.PlatformContext(t.Context(), store.PlatformScheduler),
				func(ctx context.Context, tx *store.Queries) error {
					var err error
					start, err = tx.StartWorkflowChildAdmitted(ctx, waitID, workflows.ChildDeadline, nil)
					return err
				}))
			require.True(t, start.Started)

			var deadline time.Time
			require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT deadline_at FROM runs WHERE id = $1`, start.ChildRunID).Scan(&deadline))
			if tt.wantOwn {
				assert.WithinDuration(t, time.Now().Add(tt.own), deadline, 30*time.Second, "the earlier own timeout is kept")
				assert.True(t, deadline.Before(parentDeadline))
				return
			}
			assert.WithinDuration(t, parentDeadline, deadline, time.Millisecond, "the child gets the deadline of its parent")
		})
	}
}

// WFL-236: a child that finds its project at a run limit is tried again after the time its wait has been open,
// from 1 s and doubling, and never later than 60 s: a wait open for ten minutes is tried again in 60 s.
func TestInvoke_WFL236_TheRetryOfAChildAtTheQuotaNeverWaitsMoreThanSixtySeconds(t *testing.T) {
	s := newSelectDB(t, "workflows-p530-wf236")
	atLimit := func(context.Context, store.DBTX, string) (bool, error) { return false, nil }
	for _, tt := range []struct {
		name     string
		openFor  time.Duration
		min, max time.Duration
	}{
		{"just opened: 1 s", 0, 900 * time.Millisecond, 2 * time.Second},
		{"open for 8 s: 8 s", 8 * time.Second, 7 * time.Second, 10 * time.Second},
		{"open for 10 minutes: capped at 60 s", 10 * time.Minute, 58 * time.Second, 62 * time.Second},
		{"open for 3 hours: capped at 60 s", 3 * time.Hour, 58 * time.Second, 62 * time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			run := s.runAt(t, 0, nil)
			saved := s.open(t, run, 0, invokeStepOf("child", store.WorkflowInvokeTarget{Kind: store.InvokeJob, Slug: s.jobSlug}))
			require.Equal(t, store.StepStateWaiting, saved.State)
			var waitID string
			require.NoError(t, s.pool.QueryRow(t.Context(), `
				UPDATE workflow_run_waits SET opened_at = now() - $2::interval WHERE run_id = $1 RETURNING id::text`,
				run, tt.openFor.String()).Scan(&waitID))

			var start store.WorkflowChildStart
			require.NoError(t, s.q.RunInTx(store.PlatformContext(t.Context(), store.PlatformScheduler),
				func(ctx context.Context, tx *store.Queries) error {
					var err error
					start, err = tx.StartWorkflowChildAdmitted(ctx, waitID, workflows.ChildDeadline, atLimit)
					return err
				}))
			require.True(t, start.Limited, "no child starts at the limit")
			assert.False(t, start.Started)

			var delay time.Duration
			var seconds float64
			require.NoError(t, s.pool.QueryRow(t.Context(),
				`SELECT extract(epoch FROM fire_at - now()) FROM timers WHERE kind = $1 AND subject_id = $2`,
				store.TimerWorkflowInvoke, waitID).Scan(&seconds))
			delay = time.Duration(seconds * float64(time.Second))
			assert.GreaterOrEqual(t, delay, tt.min)
			assert.LessOrEqual(t, delay, tt.max)
			assert.Zero(t, s.countOf(t, `SELECT count(*) FROM runs WHERE parent_run_id = $1`, run), "no child exists")
		})
	}
}

// A child workflow ends by the run timeout of its own version too, when that is the earliest of the three times.
func TestInvoke_WFL160_AChildWorkflowKeepsItsOwnRunTimeout(t *testing.T) {
	s := newSelectDB(t, "workflows-wfl160-child")
	for _, tt := range []struct {
		name                    string
		parent, invoke, version time.Duration
		want                    time.Duration
	}{
		{"its own timeout is the earliest", time.Hour, 30 * time.Minute, 5 * time.Minute, 5 * time.Minute},
		{"only its own timeout is set", 0, 0, 5 * time.Minute, 5 * time.Minute},
		{"the invoke ends first", time.Hour, 5 * time.Minute, 30 * time.Minute, 5 * time.Minute},
		{"the parent ends first", 5 * time.Minute, 0, 30 * time.Minute, 5 * time.Minute},
		{"nothing sets one", 0, 0, 0, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			slug, workflow, version := "child-"+uuid.NewString(), uuid.NewString(), uuid.NewString()
			_, err := s.pool.Exec(t.Context(), `INSERT INTO workflows (id, project_id, slug) VALUES ($1, $2, $3)`, workflow, s.project, slug)
			require.NoError(t, err)
			_, err = s.pool.Exec(t.Context(), `
				INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
					dispatch_mode, queue_name, protocol_version, run_timeout_ms)
				VALUES ($1, $2, $3, 'v1', decode(repeat('ab', 32), 'hex'), $4, 3, 'worker', 'default', '1.0', NULLIF($5::bigint, 0))`,
				version, s.project, workflow, slug, tt.version.Milliseconds())
			require.NoError(t, err)
			_, err = s.pool.Exec(t.Context(), `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, workflow, version)
			require.NoError(t, err)

			var parentDeadline *time.Time
			if tt.parent > 0 {
				parentDeadline = new(time.Now().Add(tt.parent))
			}
			run := s.runAt(t, 0, parentDeadline)
			s.open(t, run, 0, invokeStepOf("child", store.WorkflowInvokeTarget{
				Kind: store.InvokeWorkflow, Slug: slug, Input: json.RawMessage(`{}`), TimeoutMs: tt.invoke.Milliseconds(),
			}))
			var waitID string
			require.NoError(t, s.pool.QueryRow(t.Context(),
				`SELECT id::text FROM workflow_run_waits WHERE run_id = $1`, run).Scan(&waitID))
			var start store.WorkflowChildStart
			require.NoError(t, s.q.RunInTx(store.PlatformContext(t.Context(), store.PlatformScheduler),
				func(ctx context.Context, tx *store.Queries) error {
					var err error
					start, err = tx.StartWorkflowChildAdmitted(ctx, waitID, workflows.ChildDeadline, nil)
					return err
				}))
			require.True(t, start.Started)

			var deadline *time.Time
			var timers int
			require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT deadline_at FROM runs WHERE id = $1`, start.ChildRunID).Scan(&deadline))
			require.NoError(t, s.pool.QueryRow(t.Context(),
				`SELECT count(*) FROM timers WHERE kind = 'run_deadline' AND subject_id = $1`, start.ChildRunID).Scan(&timers))
			if tt.want == 0 {
				assert.Nil(t, deadline)
				assert.Zero(t, timers)
				return
			}
			require.NotNil(t, deadline)
			assert.WithinDuration(t, time.Now().Add(tt.want), *deadline, 30*time.Second)
			assert.Equal(t, 1, timers, "the timer that ends the child")
		})
	}
}
