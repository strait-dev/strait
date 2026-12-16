//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// insertJournalRow saves one step of runID straight into the journal, as a save does.
func insertJournalRow(ctx context.Context, t *testing.T, runID, projectID string) {
	t.Helper()
	_, err := testDB.Pool.Exec(ctx, journalRowSQL, runID, projectID)
	require.NoError(t, err)
}

const journalRowSQL = `
		INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state, result)
		VALUES ($1, gen_random_uuid(), $2, 0, 1, '', 'charge', 'run', 'completed', '{"ok": true}')`

func TestRetentionDeletesTheJournal_WFL243(t *testing.T) {
	t.Parallel()
	q := mustStore(t)
	f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
	ctx := f.ctx

	insertRun := func(finished time.Time) string {
		t.Helper()
		id := newID()
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id, payload,
				attempt, max_attempts, ready_generation, created_at, finished_at)
			VALUES ($1, $2, 'workflow', 'completed', 'http', $3, $4, '{}', 1, 3, 1, $5, $5)`,
			id, f.project, f.workflow, f.versions["v1"], finished)
		require.NoError(t, err)
		return id
	}
	old := insertRun(time.Now().Add(-40 * 24 * time.Hour))
	kept := insertRun(time.Now())
	for range 3 {
		insertJournalRow(ctx, t, old, f.project)
	}
	insertJournalRow(ctx, t, kept, f.project)
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO workflow_run_pauses (run_id, project_id, ready_generation, waits_resolved) VALUES ($1, $2, 1, 0)`,
		old, f.project)
	require.NoError(t, err)

	deleted, err := retainFor(ctx, q, f.project, 30*24*time.Hour)
	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted)

	count := func(table, runID string) int {
		t.Helper()
		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM `+table+` WHERE run_id = $1`, runID).Scan(&n))
		return n
	}
	assert.Zero(t, count("workflow_run_steps", old), "the journal of a deleted run goes with it")
	assert.Zero(t, count("workflow_run_pauses", old), "the pause of a deleted run goes with it")
	assert.Equal(t, 1, count("workflow_run_steps", kept), "a kept run keeps its journal")

	var orphans int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT count(*) FROM workflow_run_steps s
		WHERE s.project_id = $1 AND NOT EXISTS (SELECT 1 FROM runs r WHERE r.id = s.run_id)`, f.project).Scan(&orphans))
	assert.Zero(t, orphans, "retention leaves no journal row without its run")
}

func TestRunDeleteTakesTheCleanupLink_WFL251(t *testing.T) {
	t.Parallel()
	q := mustStore(t)
	f := newVersionFixture(t, domain.VersionGoneMoveOn, "v1")
	ctx := f.ctx

	insertRun := func(finished time.Time) string {
		t.Helper()
		id := newID()
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, version_id, payload,
				attempt, max_attempts, ready_generation, created_at, finished_at)
			VALUES ($1, $2, 'workflow', 'completed', 'http', $3, $4, '{}', 1, 3, 1, $5, $5)`,
			id, f.project, f.workflow, f.versions["v1"], finished)
		require.NoError(t, err)
		return id
	}
	link := func(parent, cleanup string) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO workflow_cleanups (parent_run_id, cleanup_run_id, project_id) VALUES ($1, $2, $3)`,
			parent, cleanup, f.project)
		require.NoError(t, err)
	}
	links := func(runID string) int {
		t.Helper()
		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT count(*) FROM workflow_cleanups WHERE parent_run_id = $1 OR cleanup_run_id = $1`, runID).Scan(&n))
		return n
	}

	old, recent := time.Now().Add(-40*24*time.Hour), time.Now()
	bothOld := [2]string{insertRun(old), insertRun(old)}
	link(bothOld[0], bothOld[1])
	oldParent := [2]string{insertRun(old), insertRun(recent)}
	link(oldParent[0], oldParent[1])
	oldCleanup := [2]string{insertRun(recent), insertRun(old)}
	link(oldCleanup[0], oldCleanup[1])
	kept := [2]string{insertRun(recent), insertRun(recent)}
	link(kept[0], kept[1])

	t.Run("WFL-251 retention deletes the cleanup link with the parent or the cleanup run", func(t *testing.T) {
		deleted, err := retainFor(ctx, q, f.project, 30*24*time.Hour)
		require.NoError(t, err)
		assert.EqualValues(t, 4, deleted)
		assert.Zero(t, links(bothOld[0]), "both runs gone")
		assert.Zero(t, links(oldParent[1]), "the parent gone, its cleanup run kept")
		assert.Zero(t, links(oldCleanup[0]), "the cleanup run gone, its parent kept")
		assert.Equal(t, 1, links(kept[0]), "the link of two kept runs stays")
	})

	t.Run("WFL-251 the purge of the project leaves no cleanup link", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO projects (id, name, deleted_at) VALUES ($1, $2, now() - interval '1 day')
			ON CONFLICT (id) DO UPDATE SET deleted_at = now() - interval '1 day'`, f.project, "purge "+f.project)
		require.NoError(t, err)
		for range 20 {
			batch, err := q.PurgeProjectBatch(ctx, f.scope, time.Now(), 1000)
			require.NoError(t, err)
			if batch.Done {
				break
			}
		}
		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM workflow_cleanups WHERE project_id = $1`, f.project).Scan(&n))
		assert.Zero(t, n)
	})
}
