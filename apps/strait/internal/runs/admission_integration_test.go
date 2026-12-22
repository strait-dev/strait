//go:build integration

package runs_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/runs"
	"strait/internal/store"
)

// The statement timeout of an admission used to end the wait for a lock before the lock timeout did, so a
// trigger behind a busy lock failed as a slow statement and not as contention that a retry gets past.
func TestAdmissionGuard_ContendedLockIsBusy(t *testing.T) {
	env := newIntegrationEnv(t)
	ctx := context.Background()
	job := env.job(t, "admission-contended")
	_, err := env.db.Pool.Exec(ctx, `INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, 100)`, job.ProjectID)
	require.NoError(t, err)
	limits := &store.ProjectQuota{ProjectID: job.ProjectID, MaxQueuedRuns: 100}
	key := store.ProjectAdmissionLockKey(job.ProjectID)

	for _, tc := range []struct {
		name, lock string
		args       []any
	}{
		{"RUNS-521 the admission lock of the project", `SELECT pg_advisory_xact_lock($1::int, $2::int)`, []any{key.Class, key.Object}},
		{"RUNS-521 the settings row of the project", `SELECT 1 FROM project_settings WHERE project_id = $1 FOR UPDATE`, []any{job.ProjectID}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			holder, err := env.db.Pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = holder.Rollback(ctx) }()
			_, err = holder.Exec(ctx, tc.lock, tc.args...)
			require.NoError(t, err)
			created := false
			create := func(context.Context, store.DBTX) error { created = true; return nil }
			admission := runs.Admission{Store: env.store}

			err = admission.Guard(ctx, job, limits, create)
			require.ErrorIs(t, err, runs.ErrAdmissionBusy)
			assert.False(t, created)

			require.NoError(t, holder.Rollback(ctx))
			require.NoError(t, admission.Guard(ctx, job, limits, create), "the same trigger may be sent again")
			assert.True(t, created)
		})
	}
}
