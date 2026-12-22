//go:build integration

package rest

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
)

// storedTrigger is what one project's triggers left behind. Counted is their usage, on a lease or in the daily total.
type storedTrigger struct{ Runs, Events, Markers, Counted int }

func storedTriggers(t *testing.T, rig *wireRig, project wireProject) storedTrigger {
	t.Helper()
	var stored storedTrigger
	require.NoError(t, rig.db.Pool.QueryRow(t.Context(), `
		SELECT (SELECT count(*) FROM runs WHERE project_id = $1::uuid),
		       (SELECT count(*) FROM event_outbox WHERE project_id = $1::uuid AND topic = 'run.created'),
		       (SELECT count(*) FROM strait_pgque_ready_events e JOIN runs r ON r.id = e.run_id WHERE r.project_id = $1::uuid),
		       (SELECT COALESCE(sum(amount), 0) FROM usage_daily WHERE project_id = $1::uuid AND meter = 'runs')
		       + (SELECT COALESCE(sum(s.consumed), 0) FROM usage_lease_shards s JOIN usage_leases l ON l.id = s.lease_id
		          WHERE l.project_id = $1::uuid AND l.meter = 'runs')`, project.id).
		Scan(&stored.Runs, &stored.Events, &stored.Markers, &stored.Counted))
	return stored
}

// A trigger with no key and no limit has one thing to store, so its transaction is one statement.
func TestPlainTriggerIsOneStatement(t *testing.T) {
	rig := newWireRig(t, wireOptions{bucket: standardBucket})

	t.Run("RUNS-522 it is one round trip of two statements and stores all a run needs", func(t *testing.T) {
		project := rig.project(t, "one-trip", false)
		const warm = 20
		for range warm {
			rec := rig.trigger(project, "")
			require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		}
		before := storedTriggers(t, rig, project)
		require.Equal(t, storedTrigger{Runs: warm, Events: warm, Markers: warm, Counted: warm}, before)

		rec := rig.trigger(project, "")
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		trips := rig.log.of("pg")
		require.Len(t, trips, 1, rig.log.String())
		require.Len(t, trips[0].statements, 2, rig.log.String())
		assert.Contains(t, trips[0].statements[0], "set_config('app.current_project_id'")
		assert.Contains(t, trips[0].statements[1], "WITH run_projects")
		assert.Equal(t, storedTrigger{Runs: warm + 1, Events: warm + 1, Markers: warm + 1, Counted: warm + 1}, storedTriggers(t, rig, project))
	})

	t.Run("RUNS-522 a run its canary sends to a worker queue is stored by a transaction instead", func(t *testing.T) {
		project := rig.project(t, "one-trip-canary", false)
		first := rig.trigger(project, "")
		require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
		_, err := rig.db.Pool.Exec(t.Context(), `
			INSERT INTO job_versions (project_id, job_id, version, name, slug, endpoint_url, max_attempts, timeout_secs, dispatch_mode, queue_name, version_id)
			SELECT project_id, job_id, 2, name, slug, endpoint_url, max_attempts, timeout_secs, 'worker', 'gpu', gen_random_uuid()
			FROM job_versions WHERE job_id = $1::uuid AND version = 1`, project.jobID)
		require.NoError(t, err)
		_, err = rig.db.Pool.Exec(t.Context(), `
			INSERT INTO canary_deployments (job_id, project_id, source_version, target_version, traffic_pct, status)
			VALUES ($1::uuid, $2::uuid, 1, 2, 100, 'active')`, project.jobID, project.id)
		require.NoError(t, err)

		rec := rig.trigger(project, "")
		require.Equal(t, http.StatusCreated, rec.Code, rec.Body.String())
		assert.Equal(t, storedTrigger{Runs: 2, Events: 2, Markers: 2, Counted: 2}, storedTriggers(t, rig, project))
		var onQueue int
		require.NoError(t, rig.db.Pool.QueryRow(t.Context(),
			`SELECT count(*) FROM runs WHERE project_id = $1::uuid AND dispatch_mode = 'worker' AND queue_name = 'gpu'`, project.id).Scan(&onQueue))
		assert.Equal(t, 1, onQueue)
	})

	t.Run("RUNS-522 a job that is gone is refused and stores nothing", func(t *testing.T) {
		project := rig.project(t, "one-trip-gone", false)
		first := rig.trigger(project, "")
		require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
		_, err := rig.db.Pool.Exec(t.Context(), `UPDATE projects SET deleted_at = now() WHERE id = $1::uuid`, project.id)
		require.NoError(t, err)

		rec := rig.trigger(project, "")
		assert.GreaterOrEqual(t, rec.Code, http.StatusBadRequest, rec.Body.String())
		assert.Less(t, rec.Code, http.StatusInternalServerError, rec.Body.String())
		assert.Equal(t, 1, storedTriggers(t, rig, project).Runs)
	})

	t.Run("RUNS-522 a trigger whose session dies while it commits is a 503 that says so", func(t *testing.T) {
		project := rig.project(t, "one-trip-lost", false)
		first := rig.trigger(project, "")
		require.Equal(t, http.StatusCreated, first.Code, first.Body.String())
		tx, err := rig.db.Pool.Begin(t.Context())
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(t.Context()) }()
		_, err = tx.Exec(t.Context(), `SELECT 1 FROM projects WHERE id = $1::uuid FOR UPDATE`, project.id)
		require.NoError(t, err)

		answer := make(chan [2]any, 1)
		caller := tasks.New(t)
		caller.Go(func() {
			rec := rig.trigger(project, "")
			answer <- [2]any{rec.Code, rec.Body.String()}
		})
		require.Eventually(t, func() bool {
			var ended int
			err := rig.db.Pool.QueryRow(t.Context(), `SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE 'WITH run_projects%'`).Scan(&ended)
			return err == nil && ended == 1
		}, 5*time.Second, 5*time.Millisecond)
		caller.Wait()
		got := <-answer
		assert.Equal(t, http.StatusServiceUnavailable, got[0], got[1])
		assert.Contains(t, got[1], "may or may not have been stored")
		require.NoError(t, tx.Rollback(t.Context()))
		assert.Equal(t, 1, storedTriggers(t, rig, project).Runs)
	})
}
