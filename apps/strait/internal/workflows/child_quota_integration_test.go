//go:build integration

package workflows_test

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	"strait/internal/testutil/tracelog"
	"strait/internal/workflows"
)

// admissionChildren is specs/admission with child starts of invokes. Hidden covers the lock, the count and the
// decision of a child batch, which run while the test waits for it.
var admissionChildren = tracelog.Model{
	Spec:   filepath.Join("..", "..", "specs", "admission", "Admission.tla"),
	Config: filepath.Join("..", "..", "specs", "admission", "AdmissionChildren.cfg"), Hidden: 3,
}

// childQuota is a selectDB whose project allows one queued run, with the child limits the server sets.
type childQuota struct {
	*selectDB
	job string
}

func newChildQuota(t *testing.T, name string) *childQuota {
	t.Helper()
	s := newSelectDB(t, name)
	_, err := s.pool.Exec(t.Context(), `INSERT INTO project_settings (project_id) VALUES ($1) ON CONFLICT DO NOTHING`, s.project)
	require.NoError(t, err)
	c := &childQuota{selectDB: s}
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT id::text FROM jobs WHERE slug = $1`, s.jobSlug).Scan(&c.job))
	return c
}

func (c *childQuota) admit() store.WorkflowChildAdmit {
	quotas := func(context.Context, store.DBTX, string) (*store.ProjectQuota, error) {
		return &store.ProjectQuota{MaxQueuedRuns: 1}, nil
	}
	return runs.Admission{Store: c.q}.AdmitChild(quotas)
}

// parent writes a running workflow run of a workflow of the project, holding its slot as a claim takes it, so the
// counts of the run quotas read it as running, not queued.
func (c *childQuota) parent(t *testing.T) string {
	t.Helper()
	workflow := uuid.NewString()
	_, err := c.pool.Exec(t.Context(), `INSERT INTO workflows (id, project_id, slug) VALUES ($1, $2, $3)`,
		workflow, c.project, "wf-"+workflow)
	require.NoError(t, err)
	run := c.run(t)
	_, err = c.pool.Exec(t.Context(), `UPDATE runs SET definition_id = $2 WHERE id = $1`, run, workflow)
	require.NoError(t, err)
	_, err = c.pool.Exec(t.Context(), `
		INSERT INTO run_slots (run_id, project_id, environment_id, definition_id, queue_name)
		SELECT id, project_id, environment_id, definition_id, queue_name FROM runs WHERE id = $1`, run)
	require.NoError(t, err)
	return run
}

// invoke opens the invoke step "mail" of the run, whose child is due at once.
func (c *childQuota) invoke(t *testing.T, run string, timeout time.Duration) {
	t.Helper()
	c.open(t, run, 0, store.WorkflowWaitStep{
		Key: domain.StepKey("", "mail", 0), Name: "mail", Type: string(domain.StepTypeInvoke),
		Waits: []store.WorkflowWaitSpec{{Kind: store.WorkflowWaitInvoke, Invoke: &store.WorkflowInvokeTarget{
			Kind: store.InvokeJob, Slug: c.jobSlug, Input: json.RawMessage(`{"n":1}`), TimeoutMs: timeout.Milliseconds(),
		}}},
	})
}

// fireAdmitted fires every due timer of workflow waits with the child limits, as the server's timer driver does.
func (c *childQuota) fireAdmitted(t *testing.T) {
	t.Helper()
	timers := workflows.NewWaitTimers(c.q, nil, nil).AdmitChildren(c.admit())
	for {
		taken, err := timers.FireTaken(context.Background(), func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
			return q.TakeDueTimers(ctx, timers.TimerKinds(), 100)
		})
		require.NoError(t, err)
		if len(taken) == 0 {
			return
		}
	}
}

// queuedJobRun inserts a queued job run of the project through db, which counts against its quota.
func (c *childQuota) queuedJobRun(t *testing.T, db store.DBTX) string {
	t.Helper()
	id := uuid.Must(uuid.NewV7()).String()
	_, err := db.Exec(context.Background(), `
		INSERT INTO runs (id, project_id, kind, definition_id, state, created_at, queued_at, attempt)
		VALUES ($1, $2, 'job', $3, 'queued', clock_timestamp(), now(), 0)`, id, c.project, c.job)
	require.NoError(t, err)
	return id
}

// children counts the child runs of the run.
func (c *childQuota) children(t *testing.T, run string) int {
	t.Helper()
	var n int
	require.NoError(t, c.pool.QueryRow(t.Context(), `SELECT count(*) FROM runs WHERE parent_run_id = $1`, run).Scan(&n))
	return n
}

// invokeTimer returns the fire time of the run's invoke timer, and whether it has one.
func (c *childQuota) invokeTimer(t *testing.T, run string) (time.Duration, bool) {
	t.Helper()
	var in *float64
	require.NoError(t, c.pool.QueryRow(t.Context(), `
		SELECT extract(epoch FROM min(t.fire_at) - now())::float8 FROM timers t
		JOIN workflow_run_waits w ON t.subject_id = w.id::text
		WHERE t.kind = 'workflow_invoke' AND w.run_id = $1`, run).Scan(&in))
	if in == nil {
		return 0, false
	}
	return time.Duration(*in * float64(time.Second)), true
}

// dueInvoke makes the run's invoke timer due now, as the clock reaching it would.
func (c *childQuota) dueInvoke(t *testing.T, run string) {
	t.Helper()
	tag, err := c.pool.Exec(t.Context(), `
		UPDATE timers SET fire_at = now() - interval '1 second'
		WHERE kind = 'workflow_invoke' AND subject_id IN (SELECT id::text FROM workflow_run_waits WHERE run_id = $1)`, run)
	require.NoError(t, err)
	require.Equal(t, int64(1), tag.RowsAffected(), "the invoke has one timer")
}

func childAdmissionState(t *testing.T, db store.DBTX, project string, free bool) tracelog.State {
	t.Helper()
	var queued int
	require.NoError(t, db.QueryRow(context.Background(),
		`SELECT count(*) FROM runs WHERE project_id = $1 AND kind = 'job' AND state IN ('queued', 'scheduled')`, project).
		Scan(&queued))
	state := tracelog.State{"runs": queued}
	if free {
		state["lockA"] = "none"
	}
	return state
}

// The child of an invoke takes the run quota a trigger takes (decision of the founder, 2026-12-15). Its timer batch
// takes the project's admission lock before it locks the parent run: while a schedule fire holds the lock, the
// batch waits for it and the parent stays free, so a trigger that holds the lock and waits for the parent cannot
// deadlock with it (specs/lockorder, LockOrderBrokenChildStart). The fire fills the quota of one; the batch then
// counts that run, starts no child and arms its timer again 1 s later (specs/admission, AdmissionBrokenChildren,
// NeverOverQuota). Once the run ends, the next fire of the timer starts the child.
func TestConform_WFL236_AChildAtTheRunQuotaWaitsForAPlaceAndTakesTheLockBeforeItsParent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := newChildQuota(t, "child-quota-lock")
	parent := c.parent(t)
	c.invoke(t, parent, time.Hour)

	var log tracelog.Log
	log.See(childAdmissionState(t, c.pool, c.project, true))

	fire, err := c.pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = fire.Rollback(context.WithoutCancel(ctx)) })
	require.NoError(t, log.Do("FireLock", func() (tracelog.State, error) {
		return childAdmissionState(t, fire, c.project, false), store.LockProjectAdmission(ctx, fire, c.project)
	}))

	group := tasks.New(t)
	group.Go(func() { c.fireAdmitted(t) })
	require.Eventually(t, func() bool {
		var waiting bool
		err := c.pool.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted)`).Scan(&waiting)
		return err == nil && waiting
	}, 10*time.Second, 10*time.Millisecond, "the timer batch waits for the admission lock")
	probe, err := c.pool.Begin(ctx)
	require.NoError(t, err)
	_, err = probe.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR NO KEY UPDATE NOWAIT`, parent)
	require.NoError(t, err, "the batch waiting for the admission lock holds no lock on the parent run")
	require.NoError(t, probe.Rollback(ctx))
	log.See(childAdmissionState(t, fire, c.project, false))

	require.NoError(t, log.Do("Count", func() (tracelog.State, error) {
		return childAdmissionState(t, fire, c.project, false), nil
	}))
	var filler string
	require.NoError(t, log.Do("Insert", func() (tracelog.State, error) {
		filler = c.queuedJobRun(t, fire)
		return childAdmissionState(t, fire, c.project, false), nil
	}))
	require.NoError(t, log.Do("Commit", func() (tracelog.State, error) {
		if err := fire.Commit(ctx); err != nil {
			return nil, err
		}
		return childAdmissionState(t, c.pool, c.project, false), nil
	}))
	require.NoError(t, log.Do("ChildCommit", func() (tracelog.State, error) {
		group.Wait()
		return childAdmissionState(t, c.pool, c.project, true), nil
	}))
	assert.Zero(t, c.children(t, parent), "no child starts past the quota")
	in, ok := c.invokeTimer(t, parent)
	require.True(t, ok, "the invoke is tried again")
	assert.InDelta(t, time.Second.Seconds(), in.Seconds(), 0.5, "the first retry is 1 s later")
	assert.Equal(t, store.StepStateWaiting, c.decisionOf(t, parent, "mail").State)

	require.NoError(t, log.Do("End", func() (tracelog.State, error) {
		err := c.q.UpdateRunStatus(ctx, filler, domain.RunStateQueued, domain.RunStateCanceled,
			map[string]any{"finished_at": time.Now(), "error": "canceled by a person"})
		return childAdmissionState(t, c.pool, c.project, true), err
	}))
	require.NoError(t, log.Do("ChildRetry", func() (tracelog.State, error) {
		c.dueInvoke(t, parent)
		return childAdmissionState(t, c.pool, c.project, true), nil
	}))
	require.NoError(t, log.Do("ChildCommit", func() (tracelog.State, error) {
		c.fireAdmitted(t)
		return childAdmissionState(t, c.pool, c.project, true), nil
	}))
	assert.Equal(t, 1, c.children(t, parent), "the child starts once a place is free")
	tracelog.Conform(t, &log, admissionChildren)
}

// At the run quota the step of an invoke waits, its timer armed again with a delay that doubles with the time it
// has waited, and fails with strait.quota_exceeded only once the invoke's own timeout passed (specs/workflowwait,
// WorkflowWaitBrokenQuotaAtOnce, QuotaFailsAtTimeout). No child starts at any time.
func TestIntegration_WFL236_AnInvokeAtTheRunQuotaFailsWithQuotaExceededOnlyAtItsTimeout(t *testing.T) {
	t.Parallel()
	c := newChildQuota(t, "child-quota-timeout")
	parent := c.parent(t)
	c.queuedJobRun(t, c.pool)
	c.invoke(t, parent, time.Minute)

	c.fireAdmitted(t)
	assert.Zero(t, c.children(t, parent))
	assert.Equal(t, store.StepStateWaiting, c.decisionOf(t, parent, "mail").State, "the step waits at the quota")
	in, ok := c.invokeTimer(t, parent)
	require.True(t, ok)
	assert.InDelta(t, 1, in.Seconds(), 0.5, "the first retry is 1 s later")

	// Ten seconds open: the next retry is ten seconds later.
	_, err := c.pool.Exec(t.Context(), `UPDATE workflow_run_waits SET opened_at = now() - interval '10 seconds' WHERE run_id = $1`, parent)
	require.NoError(t, err)
	c.dueInvoke(t, parent)
	c.fireAdmitted(t)
	in, ok = c.invokeTimer(t, parent)
	require.True(t, ok)
	assert.InDelta(t, 10, in.Seconds(), 1, "the delay grows with the time the step waited")
	assert.Zero(t, c.children(t, parent))

	// Past the invoke's own timeout the step fails, typed.
	_, err = c.pool.Exec(t.Context(), `UPDATE workflow_run_waits SET opened_at = now() - interval '61 seconds' WHERE run_id = $1`, parent)
	require.NoError(t, err)
	c.dueInvoke(t, parent)
	c.fireAdmitted(t)
	row := c.decisionOf(t, parent, "mail")
	assert.Equal(t, store.StepStateFailed, row.State)
	assert.Contains(t, string(row.Error), store.ErrorTypeQuotaExceeded)
	assert.Zero(t, c.children(t, parent), "the quota was never passed")
	_, ok = c.invokeTimer(t, parent)
	assert.False(t, ok, "a failed step is not tried again")
}
