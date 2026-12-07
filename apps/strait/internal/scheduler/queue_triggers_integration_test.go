//go:build integration

package scheduler_test

import (
	"context"
	"testing"

	"strait/internal/scheduler"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setupQueueTriggers returns a private database because these tests change its
// triggers.
func setupQueueTriggers(t *testing.T) *testutil.TestDB {
	t.Helper()
	tdb, err := testutil.SetupTestDB(context.Background(), "../../migrations")
	require.NoError(t, err)
	t.Cleanup(func() { tdb.Cleanup(context.Background()) })
	return tdb
}

func TestEnsureQueueTriggersPresent_Happy(t *testing.T) {
	tdb := setupQueueTriggers(t)
	assert.NoError(t, scheduler.EnsureQueueTriggersPresent(context.Background(), tdb.Pool))
}

func TestEnsureQueueTriggersPresent_MissingFailsLoud(t *testing.T) {
	tdb := setupQueueTriggers(t)
	ctx := context.Background()
	_, err := tdb.Pool.Exec(ctx, `DROP TRIGGER trg_runs_queue_wake_insert_notify ON runs`)
	require.NoError(t, err)

	err = scheduler.EnsureQueueTriggersPresent(ctx, tdb.Pool)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "trg_runs_queue_wake_insert_notify")
}

func TestEnsureQueueTriggersPresent_DisabledFailsLoud(t *testing.T) {
	tdb := setupQueueTriggers(t)
	ctx := context.Background()
	_, err := tdb.Pool.Exec(ctx, `ALTER TABLE runs DISABLE TRIGGER trg_runs_queue_wake_update_notify`)
	require.NoError(t, err)

	err = scheduler.EnsureQueueTriggersPresent(ctx, tdb.Pool)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "trg_runs_queue_wake_update_notify")
}

func TestEnsureQueueTriggersPresent_DecoyTriggerDoesNotPass(t *testing.T) {
	tdb := setupQueueTriggers(t)
	ctx := context.Background()
	_, err := tdb.Pool.Exec(ctx, `
		DROP TRIGGER trg_runs_queue_wake_insert_notify ON runs;
		CREATE TEMP TABLE runs_trigger_decoy (LIKE runs INCLUDING ALL);
		CREATE TRIGGER trg_runs_queue_wake_insert_notify
		AFTER INSERT ON runs_trigger_decoy
		REFERENCING NEW TABLE AS new_rows
		FOR EACH STATEMENT
		EXECUTE FUNCTION notify_queue_wake_insert_stmt();
	`)
	require.NoError(t, err)

	err = scheduler.EnsureQueueTriggersPresent(ctx, tdb.Pool)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "trg_runs_queue_wake_insert_notify")
}
