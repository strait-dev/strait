//go:build integration

package store_test

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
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

// The calls of one worker belong to many projects and share a statement. Each is checked against
// its own project, and none waits for a lock that another transaction holds.
func TestRecordCallsSent(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	system := store.NewSystemScope("worker-dispatch")

	target := func(t *testing.T, runID string) (target *string) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT target FROM run_attempts WHERE run_id = $1`, runID).Scan(&target))
		return target
	}
	callOf := func(run *domain.JobRun, projectID string) store.SentCall {
		return store.SentCall{Scope: scopedProject(projectID), RunID: run.ID, Claim: run.ClaimGeneration, Via: store.CallPrimary}
	}

	t.Run("RUNS-416 each call is recorded in its own project only", func(t *testing.T) {
		mustClean(t, ctx)
		mine := executingRun(t, ctx, q, testutil.ID("project-runs-416-a"))
		other := executingRun(t, ctx, q, testutil.ID("project-runs-416-b"))
		canceled := executingRun(t, ctx, q, testutil.ID("project-runs-416-c"))
		foreign := executingRun(t, ctx, q, testutil.ID("project-runs-416-d"))
		_, err := q.BulkCancelRuns(ctx, []string{canceled.ID}, time.Now(), "stop")
		require.NoError(t, err)

		recorded, err := q.RecordCallsSent(ctx, system, []store.SentCall{
			callOf(foreign, mine.ProjectID), callOf(mine, mine.ProjectID),
			callOf(canceled, canceled.ProjectID), callOf(other, other.ProjectID),
		})

		require.NoError(t, err)
		assert.Equal(t, []bool{false, true, false, true}, recorded)
		for _, run := range []*domain.JobRun{mine, other} {
			got := target(t, run.ID)
			require.NotNil(t, got)
			assert.Equal(t, "http:"+strconv.FormatInt(run.ClaimGeneration, 10), *got)
		}
		assert.Nil(t, target(t, canceled.ID))
		assert.Nil(t, target(t, foreign.ID))

		_, err = q.RecordCallsSent(ctx, system, []store.SentCall{{RunID: mine.ID}})
		require.Error(t, err, "a call without a project is refused")
	})

	t.Run("RUNS-416 a batch with a locked attempt records nothing and does not wait", func(t *testing.T) {
		mustClean(t, ctx)
		free := executingRun(t, ctx, q, testutil.ID("project-runs-416-free"))
		locked := executingRun(t, ctx, q, testutil.ID("project-runs-416-locked"))
		holdRow(t, ctx, attemptRow, locked.ID)

		_, err := q.RecordCallsSent(ctx, system, []store.SentCall{callOf(free, free.ProjectID), callOf(locked, locked.ProjectID)})

		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		assert.Equal(t, "55P03", pgErr.Code)
		assert.Nil(t, target(t, free.ID))
	})
}

// BenchmarkRecordCalls times the records of the calls of one claim, each on its own and together.
func BenchmarkRecordCalls(b *testing.B) {
	ctx := context.Background()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "store-record-calls")
	require.NoError(b, err)
	b.Cleanup(func() { db.Cleanup(context.Background()) })
	require.NoError(b, db.CleanTables(ctx))
	q := store.New(db.Pool)
	calls := make([]store.SentCall, 8)
	for i := range calls {
		run := executingRun(b, ctx, q, testutil.ID("project-record-calls"))
		calls[i] = store.SentCall{Scope: scopedProject(run.ProjectID), RunID: run.ID, Claim: run.ClaimGeneration, Via: store.CallPrimary}
	}

	b.Run("alone", func(b *testing.B) {
		for b.Loop() {
			for _, call := range calls {
				if _, err := q.RecordCallSent(ctx, call.Scope, call.RunID, call.Claim, call.Via); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
	b.Run("together", func(b *testing.B) {
		for b.Loop() {
			if _, err := q.RecordCallsSent(ctx, store.NewSystemScope("worker-dispatch"), calls); err != nil {
				b.Fatal(err)
			}
		}
	})
}
