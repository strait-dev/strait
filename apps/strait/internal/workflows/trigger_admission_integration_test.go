//go:build integration

package workflows

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	"strait/internal/testutil/tracelog"
)

// admissionWorkflow is specs/admission with a workflow trigger that takes the admission lock and counts. Hidden
// covers the lock, the count and the refused insert of the trigger, which run while the test waits for it.
var admissionWorkflow = tracelog.Model{
	Spec:   filepath.Join("..", "..", "specs", "admission", "Admission.tla"),
	Config: filepath.Join("..", "..", "specs", "admission", "AdmissionWorkflow.cfg"), Hidden: 3,
}

// admissionState reads the variables of specs/admission the test can see: the project's queued runs as db sees
// them, uncommitted ones of its own transaction included, and the lock when it is free.
func admissionState(t *testing.T, db store.DBTX, project string, free bool) tracelog.State {
	t.Helper()
	var queued int
	require.NoError(t, db.QueryRow(context.Background(),
		`SELECT count(*) FROM runs WHERE project_id = $1 AND state IN ('queued', 'scheduled')`, project).Scan(&queued))
	state := tracelog.State{"runs": queued}
	if free {
		state["lockA"] = "none"
	}
	return state
}

// waitForAdmissionWaiter returns once a transaction waits for an advisory lock.
func waitForAdmissionWaiter(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting bool
		err := pool.QueryRow(context.Background(),
			`SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted)`).Scan(&waiting)
		return err == nil && waiting
	}, 10*time.Second, 10*time.Millisecond, "the workflow trigger waits for the admission lock")
}

// A workflow run counts once against the project's run quotas, as a job run does: its trigger takes the project's
// admission lock that a schedule fire holds, waits for it, counts the run the fire inserted, and is refused at the
// quota. Without the lock both would insert and the project would hold two runs over a quota of one
// (specs/admission, AdmissionFindingWorkflow, NeverOverQuota).
func TestConform_WorkflowTriggerTakesTheAdmissionLock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	w := newRegisterWorld(t)
	w.register(t, registration("v1"))
	_, err := w.pool.Exec(ctx, `INSERT INTO project_settings (project_id) VALUES ($1) ON CONFLICT DO NOTHING`, w.project)
	require.NoError(t, err)
	quota := &store.ProjectQuota{MaxQueuedRuns: 1}
	admit := func(ctx context.Context, tx store.DBTX, projectID string) error {
		return runs.Admission{}.GuardProject(ctx, tx, projectID, quota)
	}

	var log tracelog.Log
	log.See(admissionState(t, w.pool, w.project, true))

	// A schedule fire takes the project's admission lock (lockCronAdmission).
	fire, err := w.pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = fire.Rollback(context.WithoutCancel(ctx)) })
	require.NoError(t, log.Do("FireLock", func() (tracelog.State, error) {
		return admissionState(t, fire, w.project, false), store.LockProjectAdmission(ctx, fire, w.project)
	}))

	group := tasks.New(t)
	var triggerErr error
	group.Go(func() {
		_, _, triggerErr = w.service.Trigger(ctx, w.scope, &TriggerRequest{
			Slug: "order", Payload: json.RawMessage(`{}`), Admit: admit,
		})
	})
	waitForAdmissionWaiter(t, w.pool)
	log.See(admissionState(t, fire, w.project, false))

	// The fire counts under the quota and inserts its run, then commits.
	require.NoError(t, log.Do("Count", func() (tracelog.State, error) {
		return admissionState(t, fire, w.project, false), nil
	}))
	require.NoError(t, log.Do("Insert", func() (tracelog.State, error) {
		_, _, err := store.New(fire).TriggerWorkflow(ctx, w.scope, &store.WorkflowTrigger{Slug: "order", Payload: json.RawMessage(`{}`)}, nil)
		return admissionState(t, fire, w.project, false), err
	}))
	require.NoError(t, log.Do("Commit", func() (tracelog.State, error) {
		if err := fire.Commit(ctx); err != nil {
			return nil, err
		}
		group.Wait()
		return admissionState(t, w.pool, w.project, false), nil
	}))

	// The workflow trigger then held the lock, counted the fire's run and was refused.
	require.ErrorIs(t, triggerErr, runs.ErrQueuedQuota)
	require.NoError(t, log.Do("Commit", func() (tracelog.State, error) {
		return admissionState(t, w.pool, w.project, true), nil
	}))
	assert.Equal(t, 1, w.runs(t), "the quota of one holds")
	tracelog.Conform(t, &log, admissionWorkflow)
}
