//go:build integration

package queue_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// workflowCall is specs/workflowcall. A call runs steps of the client between its claim and its save that a
// test of the queue does not see.
var workflowCall = tracelog.Model{
	Spec:   filepath.Join("..", "..", "specs", "workflowcall", "WorkflowCall.tla"),
	Hidden: 3,
}

// workflowQueueDB is a database of its own, so no other test's claim takes its workflow runs off the route
// the HTTP jobs share.
type workflowQueueDB struct {
	*testutil.TestDB

	q       *queue.PgQueQueue
	project string
}

func newWorkflowQueueDB(t *testing.T) *workflowQueueDB {
	t.Helper()
	ctx := t.Context()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "queue-workflow-runs")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.WithoutCancel(ctx)) })
	w := &workflowQueueDB{TestDB: db, q: queueOn(t, db.Pool), project: newID()}
	require.NoError(t, store.New(db.Pool).CreateProject(ctx, &domain.Project{ID: w.project, OrgID: "org-wf", Name: "wf"}))
	return w
}

// create writes a workflow of one version served in mode, and a queued run of it, the way a trigger does: the
// run and its ready event in one transaction. It returns the run and whether its event was sent.
func (w *workflowQueueDB) create(t *testing.T, mode domain.ExecutionMode) (runID string, sent bool) {
	t.Helper()
	ctx := t.Context()
	workflow, version, endpoint := newID(), newID(), newID()
	runID = newID()
	var endpointID any
	if mode == domain.ExecutionModeHTTP {
		endpointID = endpoint
	}
	err := pgx.BeginFunc(ctx, w.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			WITH e AS (INSERT INTO workflow_endpoints (id, project_id, url, signing_secret)
			           VALUES ($4, $1, 'https://example.com/workflows', 'secret')),
			     f AS (INSERT INTO workflows (id, project_id, slug) VALUES ($2::uuid, $1, 'checkout-' || $2::text)),
			     v AS (INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name,
			               max_attempts, dispatch_mode, endpoint_id, queue_name, protocol_version)
			           VALUES ($3, $1, $2, 'v1', sha256('v1'::bytea), 'checkout', 3, $5, $6, 'default', '1.0'))
			INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts,
				dispatch_mode, queue_name, priority, queued_at)
			VALUES ($7, $1, 'workflow', $2, $3, 'queued', 1, 3, $5, 'default', 5, now())`,
			w.project, workflow, version, endpoint, string(mode), endpointID, runID); err != nil {
			return err
		}
		var err error
		sent, err = w.q.AnnounceWorkflowRunInTx(ctx, tx, queue.WorkflowRunReady{
			RunID: runID, ProjectID: w.project, Priority: 5, Mode: mode,
		})
		return err
	})
	require.NoError(t, err)
	return runID, sent
}

// claimUntil claims on the HTTP route until it gets a run or the time runs out.
func (w *workflowQueueDB) claimUntil(t *testing.T, wait time.Duration) []domain.JobRun {
	t.Helper()
	deadline := time.Now().Add(wait)
	for {
		claimed, err := w.q.DequeueN(t.Context(), 10)
		require.NoError(t, err)
		if len(claimed) > 0 || time.Now().After(deadline) {
			return claimed
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A triggered workflow run gets its ready event with the run, and the claim of the HTTP runs takes it as it
// takes a job run: running, with an open attempt at the claim it names, and its kind, so the executor hands
// it to the workflow engine and not to the job dispatch (WFL-001, the first call; WFL-007, a run is claimed
// once). The recording is checked against specs/workflowcall: Claim is pgQueClaimSQL.
func TestConform_WorkflowRunReadyEventAndClaim_WFL001_WFL007(t *testing.T) {
	t.Parallel()
	w := newWorkflowQueueDB(t)
	r := wftrace.New(wftrace.Vars{})
	require.NoError(t, r.See(wftrace.Run("queued"), wftrace.Set("claim", 0), wftrace.Set("open", false),
		wftrace.Step("1", 0), wftrace.Step("2", 0), wftrace.Step("3", 0), wftrace.Set("wait", "none")))

	runID, sent := w.create(t, domain.ExecutionModeHTTP)
	require.True(t, sent)

	claimed := w.claimUntil(t, 5*time.Second)
	require.Len(t, claimed, 1)
	run := claimed[0]
	assert.Equal(t, runID, run.ID)
	assert.Equal(t, domain.RunKindWorkflow, run.Kind)
	assert.Equal(t, domain.RunStateRunning, run.Status)

	var state string
	var claim, attemptClaim int64
	var open bool
	require.NoError(t, w.Pool.QueryRow(t.Context(), `
		SELECT r.state, r.ready_generation, a.claim_generation, a.outcome IS NULL
		FROM runs r JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
		WHERE r.id = $1`, runID).Scan(&state, &claim, &attemptClaim, &open))
	assert.Equal(t, "running", state)
	assert.Equal(t, run.ClaimGeneration, claim)
	assert.Equal(t, claim, attemptClaim, "the open attempt is the lease of this claim")
	assert.True(t, open)
	// The model numbers the claims of a run from 1; the run's first claim is its first generation.
	require.NoError(t, r.Record("Claim", nil, wftrace.Run(state), wftrace.Set("claim", 1), wftrace.Set("open", open)))

	again := w.claimUntil(t, 300*time.Millisecond)
	assert.Empty(t, again, "a claimed run is not claimed twice")
	require.NoError(t, r.See())

	tracelog.Conform(t, r.Log(), workflowCall)
}

// A run of a workflow served by workers gets its ready event on the route of its project and queue, in the
// transaction that created it. The claim of the HTTP runs never takes it, nor the claim of an engine whose
// workers serve another queue; the claim of an engine with workers of its queue takes it as a workflow run,
// running with an open attempt at its claim, so the executor hands it to the workflow engine, which sends the
// call to a worker (WFL-001 on a worker; WFL-007, a run is claimed once). Claim is pgQueClaimSQL of
// specs/workflowcall.
func TestConform_WorkflowRunWorkerModeReadyEventAndClaim_WFL001_WFL007(t *testing.T) {
	t.Parallel()
	w := newWorkflowQueueDB(t)
	r := wftrace.New(wftrace.Vars{})
	require.NoError(t, r.See(wftrace.Run("queued"), wftrace.Set("claim", 0), wftrace.Set("open", false),
		wftrace.Step("1", 0), wftrace.Step("2", 0), wftrace.Step("3", 0), wftrace.Set("wait", "none")))

	runID, sent := w.create(t, domain.ExecutionModeWorker)
	require.True(t, sent)

	assert.Empty(t, w.claimUntil(t, 300*time.Millisecond), "the HTTP claim does not take a worker-mode run")
	assert.Empty(t, w.claimWorkersUntil(t, "other", 300*time.Millisecond), "workers of another queue do not serve it")

	claimed := w.claimWorkersUntil(t, "default", 5*time.Second)
	require.Len(t, claimed, 1)
	run := claimed[0]
	assert.Equal(t, runID, run.ID)
	assert.Equal(t, domain.RunKindWorkflow, run.Kind)
	assert.Equal(t, domain.ExecutionModeWorker, run.ExecutionMode)
	assert.Equal(t, domain.RunStateRunning, run.Status)

	var state string
	var claim, attemptClaim int64
	var open bool
	require.NoError(t, w.Pool.QueryRow(t.Context(), `
		SELECT r.state, r.ready_generation, a.claim_generation, a.outcome IS NULL
		FROM runs r JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = r.attempt
		WHERE r.id = $1`, runID).Scan(&state, &claim, &attemptClaim, &open))
	assert.Equal(t, "running", state)
	assert.Equal(t, run.ClaimGeneration, claim)
	assert.Equal(t, claim, attemptClaim, "the open attempt is the lease of this claim")
	require.NoError(t, r.Record("Claim", nil, wftrace.Run(state), wftrace.Set("claim", 1), wftrace.Set("open", open)))

	assert.Empty(t, w.claimWorkersUntil(t, "default", 300*time.Millisecond), "a claimed run is not claimed twice")
	require.NoError(t, r.See())

	tracelog.Conform(t, r.Log(), workflowCall)
}

// max_concurrency of a workflow holds its runs back on the park path of jobs: a claim takes as many runs as the
// limit leaves room for and parks the rest, and the end of a running run frees its slot, whose trigger releases
// the next parked run with a new ready event. No run is lost and none starts beyond the limit.
func TestWorkflowRun_MaxConcurrencyParksOnTheJobPath(t *testing.T) {
	t.Parallel()
	w := newWorkflowQueueDB(t)
	ctx := t.Context()
	workflow, version := w.createWorkflow(t, domain.ExecutionModeHTTP, 1)
	first := w.addRun(t, workflow, version, domain.ExecutionModeHTTP)
	second := w.addRun(t, workflow, version, domain.ExecutionModeHTTP)

	claimed := w.claimUntil(t, 5*time.Second)
	require.Len(t, claimed, 1, "the limit of 1 admits one run")
	assert.Equal(t, first, claimed[0].ID, "the older run starts first")

	require.Eventually(t, func() bool {
		// A claim that found no room parks the run with its event; a later claim then finds nothing.
		w.claimUntil(t, 50*time.Millisecond)
		var parked bool
		require.NoError(t, w.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM run_parked
			WHERE run_id = $1 AND released_at IS NULL)`, second).Scan(&parked))
		return parked
	}, 5*time.Second, 50*time.Millisecond, "the second run waits parked behind the limit")
	var state string
	require.NoError(t, w.Pool.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, second).Scan(&state))
	assert.Equal(t, "queued", state)

	// The end of the first run frees its slot, as every statement that moves a run out of running does.
	require.NoError(t, pgx.BeginFunc(ctx, w.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE runs SET state = 'completed', finished_at = now() WHERE id = $1`, first); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM run_slots WHERE run_id = $1`, first)
		return err
	}))

	released := w.claimUntil(t, 5*time.Second)
	require.Len(t, released, 1, "the freed slot releases the parked run")
	assert.Equal(t, second, released[0].ID)
	assert.Equal(t, domain.RunKindWorkflow, released[0].Kind)
}

// claimWorkersUntil claims as an engine whose workers serve queue of the project, until it gets a run or the time
// runs out.
func (w *workflowQueueDB) claimWorkersUntil(t *testing.T, queueName string, wait time.Duration) []domain.JobRun {
	t.Helper()
	deadline := time.Now().Add(wait)
	refs := []domain.WorkerQueueRef{{ProjectID: w.project, QueueName: queueName}}
	for {
		claimed, err := w.q.DequeueNForWorkerQueues(t.Context(), 10, refs)
		require.NoError(t, err)
		if len(claimed) > 0 || time.Now().After(deadline) {
			return claimed
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// createWorkflow writes a workflow of one version served in mode, with limit as its max_concurrency.
func (w *workflowQueueDB) createWorkflow(t *testing.T, mode domain.ExecutionMode, limit int) (workflow, version string) {
	t.Helper()
	workflow, version = newID(), newID()
	endpoint := newID()
	var endpointID any
	if mode == domain.ExecutionModeHTTP {
		endpointID = endpoint
	}
	_, err := w.Pool.Exec(t.Context(), `
		WITH e AS (INSERT INTO workflow_endpoints (id, project_id, url, signing_secret)
		           VALUES ($4, $1, 'https://example.com/workflows', 'secret')),
		     f AS (INSERT INTO workflows (id, project_id, slug, max_concurrency) VALUES ($2::uuid, $1, 'limited-' || $2::text, $7))
		INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name,
		    max_attempts, dispatch_mode, endpoint_id, queue_name, protocol_version)
		VALUES ($3, $1, $2, 'v1', sha256('v1'::bytea), 'limited', 3, $5, $6, 'default', '1.0')`,
		w.project, workflow, version, endpoint, string(mode), endpointID, limit)
	require.NoError(t, err)
	return workflow, version
}

// addRun writes a queued run of the version and its ready event in one transaction, as a trigger does.
func (w *workflowQueueDB) addRun(t *testing.T, workflow, version string, mode domain.ExecutionMode) string {
	t.Helper()
	ctx := t.Context()
	runID := newID()
	require.NoError(t, pgx.BeginFunc(ctx, w.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts,
				dispatch_mode, queue_name, priority, queued_at)
			VALUES ($1, $2, 'workflow', $3, $4, 'queued', 1, 3, $5, 'default', 5, now())`,
			runID, w.project, workflow, version, string(mode)); err != nil {
			return err
		}
		_, err := w.q.AnnounceWorkflowRunInTx(ctx, tx, queue.WorkflowRunReady{RunID: runID, ProjectID: w.project, Priority: 5, Mode: mode})
		return err
	}))
	return runID
}
