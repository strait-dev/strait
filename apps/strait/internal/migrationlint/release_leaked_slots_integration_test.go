//go:build integration

package migrationlint_test

import (
	"context"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The version before the migration that frees the slots claims left behind.
const beforeReleaseLeakedSlots = 63

// TestDB160_MigrationReleaseLeakedSlots checks that the slot and the open attempt of a run that ended are
// let go, that a run between two claims loses the slot and keeps the attempt it continues, and that
// a run which is running, or starts to run while the migration waits for it, keeps both.
func TestDB160_MigrationReleaseLeakedSlots(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	tdb, err := testutil.SetupSharedTestDB(ctx, migrationsRelPath, "migrationlint-leaked-slots")
	require.NoError(t, err)
	defer tdb.Cleanup(ctx)
	require.NoError(t, tdb.CleanTables(ctx))

	st := store.New(tdb.Pool)
	projectID := testutil.ID("project-leaked-slots")
	require.NoError(t, st.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org-leaked", Name: "leaked"}))
	job := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
	running := domain.RunStateRunning
	// A run is made running, with its slot and attempt, and then only its state is changed, which is
	// what a leak leaves.
	leaked := func(state domain.RunStateName) string {
		run := testutil.MustCreateRun(t, ctx, st, job, &testutil.RunOpts{Status: &running})
		_, err := tdb.Pool.Exec(ctx, `UPDATE runs SET state = $2 WHERE id = $1`, run.ID, state)
		require.NoError(t, err)
		return run.ID
	}
	canceled, paused := leaked(domain.RunStateCanceled), leaked(domain.RunStatePaused)
	starting, live := leaked(domain.RunStateQueued), leaked(domain.RunStateRunning)

	m := newFileMigrator(t, tdb.ConnStr)
	require.NoError(t, m.Migrate(beforeReleaseLeakedSlots))

	claim, err := tdb.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = claim.Rollback(ctx) }()
	_, err = claim.Exec(ctx, `UPDATE runs SET state = 'running' WHERE id = $1`, starting)
	require.NoError(t, err)
	var wg conc.WaitGroup
	var migrated error
	wg.Go(func() { migrated = m.Steps(1) })
	require.Eventually(t, func() bool {
		var waiting bool
		err := tdb.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting)
		return err == nil && waiting
	}, 30*time.Second, 10*time.Millisecond, "the migration never waited for the claim")
	require.NoError(t, claim.Commit(ctx))
	wg.Wait()
	require.NoError(t, migrated)

	for _, want := range []struct {
		name, run   string
		slots, open int
	}{
		{"a canceled run", canceled, 0, 0},
		{"a paused run", paused, 0, 1},
		{"a run claimed while the migration waited", starting, 1, 1},
		{"a running run", live, 1, 1},
	} {
		var slots, open int
		require.NoError(t, tdb.Pool.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM run_slots WHERE run_id = $1),
			       (SELECT count(*) FROM run_attempts WHERE run_id = $1 AND outcome IS NULL)`,
			want.run).Scan(&slots, &open))
		assert.Equal(t, want.slots, slots, "slots of %s", want.name)
		assert.Equal(t, want.open, open, "open attempts of %s", want.name)
	}
}
