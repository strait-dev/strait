//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runOutboxStates are the states the outbox events of one run announce, oldest
// first.
func runOutboxStates(t *testing.T, ctx context.Context, runID, topic string) []string {
	t.Helper()
	rows, err := testDB.Pool.Query(ctx, `
		SELECT payload->>'state' FROM event_outbox
		WHERE aggregate_type = 'run' AND aggregate_id = $1 AND topic = $2
		ORDER BY seq`, runID, topic)
	require.NoError(t, err)
	states, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return states
}

func runningRun(t *testing.T, ctx context.Context, q *store.Queries, job *domain.Job) *domain.JobRun {
	t.Helper()
	run := baseRun(job, newID())
	run.Status = domain.RunStateRunning
	require.NoError(t, q.CreateRun(ctx, run))
	return run
}

func TestRunMoveCompareAndSet(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("RUNS-092 a move from a state the run left is a conflict that writes nothing", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-092"))
		run := runningRun(t, ctx, q, job)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))

		err := q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCanceled, nil)

		require.ErrorIs(t, err, store.ErrRunConflict)
		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, got.Status)
		assert.Equal(t, []string{"completed"}, runOutboxStates(t, ctx, run.ID, "run.state_changed"))
	})

	t.Run("RUNS-094 of three writers on a running run one wins and the others conflict", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-094"))

		targets := []domain.RunStateName{domain.RunStateCompleted, domain.RunStateTimedOut, domain.RunStateCanceled}
		for range 10 {
			run := runningRun(t, ctx, q, job)
			errs := make([]error, len(targets))
			start := make(chan struct{})
			var wg conc.WaitGroup
			for i, to := range targets {
				wg.Go(func() {
					<-start
					errs[i] = q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, to, nil)
				})
			}
			close(start)
			wg.Wait()

			var winners []string
			for i, err := range errs {
				if err == nil {
					winners = append(winners, string(targets[i]))
					continue
				}
				require.ErrorIs(t, err, store.ErrRunConflict)
			}
			require.Len(t, winners, 1)
			got, err := q.GetRun(ctx, run.ID)
			require.NoError(t, err)
			assert.Equal(t, winners[0], string(got.Status))
			assert.Equal(t, winners, runOutboxStates(t, ctx, run.ID, "run.state_changed"))
		}
	})

	t.Run("RUNS-274 a heartbeat after the stale read keeps the run with its holder", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-runs-274"))
		run := runningRun(t, ctx, q, job)
		_, err := testDB.Pool.Exec(ctx,
			`UPDATE run_attempts SET heartbeat_at = now() - interval '1 hour' WHERE run_id = $1`, run.ID)
		require.NoError(t, err)
		stale, err := q.ListStaleRuns(ctx, time.Minute)
		require.NoError(t, err)
		require.Len(t, stale, 1)

		require.NoError(t, q.UpdateHeartbeat(ctx, run.ID))
		silent := store.WithRunSilentSince(ctx, run.ID, stale[0].HeartbeatAt)
		err = q.UpdateRunStatus(silent, run.ID, domain.RunStateRunning, domain.RunStateQueued,
			map[string]any{"attempt": 2})

		require.ErrorIs(t, err, store.ErrRunConflict)
		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateRunning, got.Status)
		assert.Equal(t, 1, got.Attempt)
	})
}

func TestRunTenantScope(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	// twoTenants is a dead-lettered run of one environment, and the scopes that
	// must not reach it.
	type tenants struct {
		run     *domain.JobRun
		owner   store.TenantScope
		outside map[string]store.TenantScope
	}
	seed := func(t *testing.T) tenants {
		t.Helper()
		mustClean(t, ctx)
		ownerProject := scopedProject(testutil.ID("project-runs-owner"))
		otherProject := scopedProject(testutil.ID("project-runs-other"))
		environment := func(slug string) *domain.Environment {
			env := &domain.Environment{Name: slug, Slug: slug + "-" + newID()}
			require.NoError(t, q.CreateEnvironment(ctx, ownerProject, env))
			return env
		}
		mine, sibling := environment("mine"), environment("sibling")

		job := baseJob(newID(), ownerProject.ProjectID())
		job.EnvironmentID = mine.ID
		require.NoError(t, q.CreateJob(ctx, job))
		run := baseRun(job, newID())
		run.Status = domain.RunStateDeadLetter
		run.FailureReason = domain.FailureReasonCrash
		require.NoError(t, q.CreateRun(ctx, run))

		owner, err := store.NewScope(ownerProject.ProjectID(), mine.ID)
		require.NoError(t, err)
		wrongEnvironment, err := store.NewScope(ownerProject.ProjectID(), sibling.ID)
		require.NoError(t, err)
		return tenants{run: run, owner: owner, outside: map[string]store.TenantScope{
			"another project":     otherProject,
			"another environment": wrongEnvironment,
		}}
	}

	t.Run("RUNS-284 a run outside the scope is not found and never listed", func(t *testing.T) {
		fx := seed(t)
		for name, scope := range fx.outside {
			_, err := q.GetRunScoped(ctx, scope, fx.run.ID)
			require.ErrorIs(t, err, store.ErrRunNotFound, name)
			listed, err := q.ListRunsScoped(ctx, scope, 10, nil)
			require.NoError(t, err, name)
			assert.Empty(t, listed, name)
		}
		got, err := q.GetRunScoped(ctx, fx.owner, fx.run.ID)
		require.NoError(t, err)
		assert.Equal(t, fx.run.ID, got.ID)
	})

	t.Run("REST-189 a scoped list carries summaries", func(t *testing.T) {
		fx := seed(t)
		_, err := testDB.Pool.Exec(ctx,
			`UPDATE runs SET payload = '{"a":1}', result = '{"b":2}', execution_trace = '{"total_ms":3}' WHERE id = $1`, fx.run.ID)
		require.NoError(t, err)

		listed, err := q.ListRunsScoped(ctx, fx.owner, 10, nil)
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Empty(t, listed[0].Payload)
		assert.Empty(t, listed[0].Result)
		assert.Nil(t, listed[0].ExecutionTrace)

		got, err := q.GetRunScoped(ctx, fx.owner, fx.run.ID)
		require.NoError(t, err)
		assert.JSONEq(t, `{"a":1}`, string(got.Payload))

		org, err := store.NewOrgScope("org-summaries", got.ProjectID)
		require.NoError(t, err)
		acrossOrg, err := q.ListRunsByOrg(ctx, org, 10, nil)
		require.NoError(t, err)
		require.Len(t, acrossOrg, 1)
		assert.Empty(t, acrossOrg[0].Payload)
		assert.Empty(t, acrossOrg[0].Result)
		assert.Nil(t, acrossOrg[0].ExecutionTrace)
	})

	t.Run("RUNS-285 cancel, replay, replay link, bulk and snapshot calls from outside write nothing", func(t *testing.T) {
		fx := seed(t)
		snapshot := func() string {
			var row string
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT to_jsonb(r)::text FROM runs r WHERE id = $1`, fx.run.ID).Scan(&row))
			return row
		}
		before := snapshot()

		for name, scope := range fx.outside {
			err := q.UpdateRunStatusScoped(ctx, scope, fx.run.ID, domain.RunStateQueued, domain.RunStateCanceled, nil)
			require.ErrorIs(t, err, store.ErrRunNotFound, name)
			err = q.ReplayDeadLetter(ctx, scope, fx.run.ID, nil, func(context.Context, store.DBTX) error {
				return errors.New("a run outside the scope must not be replayed")
			})
			require.ErrorIs(t, err, store.ErrRunNotFound, name)
			_, err = q.BulkCancelRunsScoped(ctx, scope, []string{fx.run.ID}, time.Now(), "outside")
			require.ErrorIs(t, err, store.ErrRunNotFound, name)
			_, err = q.GetDebugBundleScoped(ctx, scope, fx.run.ID)
			require.ErrorIs(t, err, store.ErrRunNotFound, name)
		}

		assert.Equal(t, before, snapshot())
	})
}

// A project delete and a run that starts at the same moment: whichever comes
// second sees the first.
func TestRunStartsOnlyInALiveProject(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	seed := func(t *testing.T) (store.ProjectScope, *domain.Job) {
		t.Helper()
		mustClean(t, ctx)
		project := &domain.Project{ID: newID(), OrgID: testutil.ID("org-run-delete"), Name: "run delete"}
		require.NoError(t, q.CreateProject(ctx, project))
		return scopedProject(project.ID), mustCreateJob(t, ctx, q, project.ID)
	}

	t.Run("a delete waits for a run being created and then refuses", func(t *testing.T) {
		scope, job := seed(t)
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		require.NoError(t, store.New(tx).CreateRun(ctx, baseRun(job, newID())))

		deleted := make(chan error, 1)
		var wg conc.WaitGroup
		defer wg.Wait()
		wg.Go(func() { deleted <- q.DeleteProject(ctx, scope) })
		select {
		case err := <-deleted:
			require.Failf(t, "delete did not wait", "returned %v while the run was uncommitted", err)
		case <-time.After(500 * time.Millisecond):
		}
		require.NoError(t, tx.Commit(ctx))

		require.ErrorIs(t, <-deleted, store.ErrProjectActiveRuns)
	})

	t.Run("a run waits for a delete in flight and is then refused", func(t *testing.T) {
		scope, job := seed(t)
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		require.NoError(t, store.New(tx).DeleteProject(ctx, scope))

		run := baseRun(job, newID())
		run.IdempotencyKey = "late"
		created := make(chan error, 1)
		var wg conc.WaitGroup
		defer wg.Wait()
		wg.Go(func() { created <- q.CreateRun(ctx, run) })
		select {
		case err := <-created:
			require.Failf(t, "create did not wait", "returned %v while the delete was uncommitted", err)
		case <-time.After(500 * time.Millisecond):
		}
		require.NoError(t, tx.Commit(ctx))

		require.ErrorIs(t, <-created, store.ErrJobNotFound)
		_, err = q.GetRun(ctx, run.ID)
		require.ErrorIs(t, err, store.ErrRunNotFound)
	})

	t.Run("a dead letter of a deleted project is not replayed", func(t *testing.T) {
		scope, job := seed(t)
		run := baseRun(job, newID())
		run.Status = domain.RunStateDeadLetter
		run.FailureReason = domain.FailureReasonCrash
		require.NoError(t, q.CreateRun(ctx, run))
		require.NoError(t, q.DeleteProject(ctx, scope))

		_, err := replayInStore(ctx, q, job, run.ID)

		require.ErrorIs(t, err, store.ErrRunNotFound)
		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateDeadLetter, got.Status)
	})
}
