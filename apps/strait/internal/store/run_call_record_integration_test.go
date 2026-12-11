//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The record of a call is the one write between a dispatch's inputs and its
// send, so it does not wait for the disk. Inside a caller's transaction it must
// leave that transaction's commit as durable as it was.
func TestRecordCallSentCommit(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	// A trigger notes the commit setting of every transaction that records a call.
	_, err := testDB.Pool.Exec(ctx, `
		CREATE TABLE call_record_commits (run_id uuid, setting text);
		CREATE FUNCTION note_call_record_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			INSERT INTO call_record_commits VALUES (NEW.run_id, current_setting('synchronous_commit'));
			RETURN NEW;
		END $$;
		CREATE TRIGGER note_call_record_commit AFTER UPDATE OF target ON run_attempts
			FOR EACH ROW EXECUTE FUNCTION note_call_record_commit();`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := testDB.Pool.Exec(context.Background(), `
			DROP TRIGGER note_call_record_commit ON run_attempts;
			DROP FUNCTION note_call_record_commit();
			DROP TABLE call_record_commits;`)
		assert.NoError(t, err)
	})
	noted := func(t *testing.T, runID string) (setting string) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT setting FROM call_record_commits WHERE run_id = $1`, runID).Scan(&setting))
		return setting
	}

	t.Run("RUNS-303 the record of a call commits without waiting for the disk", func(t *testing.T) {
		run := executingRun(t, ctx, q, testutil.ID("project-runs-303"))
		scope, err := store.NewProjectScope(run.ProjectID)
		require.NoError(t, err)

		recorded, err := q.RecordCallSent(ctx, scope, run.ID, run.ClaimGeneration, store.CallPrimary)
		require.NoError(t, err)
		require.True(t, recorded)

		assert.Equal(t, "off", noted(t, run.ID))
		var session string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SHOW synchronous_commit`).Scan(&session))
		assert.Equal(t, "on", session, "the setting was local to the record's transaction")
	})

	t.Run("RUNS-303 a record inside a caller transaction leaves the transaction synchronous", func(t *testing.T) {
		run := executingRun(t, ctx, q, testutil.ID("project-runs-303-tx"))
		scope, err := store.NewProjectScope(run.ProjectID)
		require.NoError(t, err)
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()

		recorded, err := store.New(tx).RecordCallSent(ctx, scope, run.ID, run.ClaimGeneration, store.CallPrimary)
		require.NoError(t, err)
		require.True(t, recorded)
		require.NoError(t, tx.Commit(ctx))

		assert.Equal(t, "on", noted(t, run.ID))
	})
}
