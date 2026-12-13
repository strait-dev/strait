//go:build integration

package queue_test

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

// waitForLockWaiter blocks until some backend of the test database waits on a lock, so a test can
// commit the lock's holder at the one moment the waiter has already taken its snapshot.
func waitForLockWaiter(ctx context.Context, t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		var n int
		err := testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&n)
		return err == nil && n > 0
	}, 10*time.Second, 5*time.Millisecond, "the cancel never reached the run's row lock")
}

// TestDUR326_ACancelSeesTheSlotAClaimTookWhileItWaited pins that a move which waited for a run's
// row lock releases the slot and ends the attempt the lock's holder committed. The statement took
// its snapshot before the claim committed, so reading run_slots and run_attempts from that
// snapshot misses the rows the claim wrote and the canceled run keeps its concurrency slot.
func TestDUR326_ACancelSeesTheSlotAClaimTookWhileItWaited(t *testing.T) {
	set := newLimitedRunSet(t, testutil.ID("cancel-snapshot"))
	set.setLimits(t, 2, 0)
	runID := set.enqueue(t, "")

	// The claim holds the run's row, as the claim statement does while it moves the run to running.
	claim, err := testDB.Pool.Begin(set.ctx)
	require.NoError(t, err)
	defer func() { _ = claim.Rollback(set.ctx) }()
	_, err = claim.Exec(set.ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE`, runID)
	require.NoError(t, err)

	type canceled struct {
		count int
		err   error
	}
	done := make(chan canceled, 1)
	go func() {
		res, err := set.st.BulkCancelRuns(set.ctx, []string{runID}, time.Now(), "test")
		done <- canceled{count: len(res), err: err}
	}()
	waitForLockWaiter(set.ctx, t)

	// The claim finishes: the run is running, holds its slot, and has an open attempt.
	_, err = claim.Exec(set.ctx, `UPDATE runs SET state = 'running', attempt = 1 WHERE id = $1`, runID)
	require.NoError(t, err)
	_, err = claim.Exec(set.ctx, `
		INSERT INTO run_slots (run_id, project_id, environment_id, definition_id, concurrency_key, queue_name)
		SELECT id, project_id, environment_id, definition_id, concurrency_key, queue_name
		FROM runs WHERE id = $1`, runID)
	require.NoError(t, err)
	_, err = claim.Exec(set.ctx, `
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, started_at)
		SELECT id, project_id, 1, ready_generation, now() FROM runs WHERE id = $1`, runID)
	require.NoError(t, err)
	require.NoError(t, claim.Commit(set.ctx))

	select {
	case got := <-done:
		require.NoError(t, got.err)
		require.Equal(t, 1, got.count, "the cancel moved the run it waited for")
	case <-time.After(20 * time.Second):
		t.Fatal("the cancel never returned after the claim committed")
	}

	var state string
	require.NoError(t, testDB.Pool.QueryRow(set.ctx, `SELECT state FROM runs WHERE id = $1`, runID).Scan(&state))
	assert.Equal(t, "canceled", state)

	var slots, openAttempts int
	require.NoError(t, testDB.Pool.QueryRow(set.ctx,
		`SELECT count(*) FROM run_slots WHERE run_id = $1`, runID).Scan(&slots))
	require.NoError(t, testDB.Pool.QueryRow(set.ctx,
		`SELECT count(*) FROM run_attempts WHERE run_id = $1 AND outcome IS NULL`, runID).Scan(&openAttempts))
	assert.Zero(t, slots, "DUR-326 a canceled run keeps no concurrency slot")
	assert.Zero(t, openAttempts, "DUR-326 a canceled run keeps no open attempt")
}

// TestACancelFreesTheSlotOfAClaimThatFollowedARequeue is the same wait with one turn more: the run is
// already running when the cancel begins, and is requeued and claimed again while the cancel waits.
// The cancel reads the slot of the first claim, which is gone, and must still free the slot of the
// second, and with it the run that waits for the job's room.
func TestDUR365_ACancelFreesTheSlotOfAClaimThatFollowedARequeue(t *testing.T) {
	set, running, parked := parkBehindOneSlot(t, "cancel-reclaimed", 1)

	// The requeue below frees the first slot, which would already release the parked run. It is put
	// back behind the second claim, as the claim that finds the job full again does.
	var queueName, payload string
	require.NoError(t, testDB.Pool.QueryRow(set.ctx,
		`DELETE FROM run_parked WHERE run_id = $1 RETURNING queue_name, payload`, parked[0]).Scan(&queueName, &payload))

	holder, err := testDB.Pool.Begin(set.ctx)
	require.NoError(t, err)
	defer func() { _ = holder.Rollback(set.ctx) }()
	_, err = holder.Exec(set.ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE`, running)
	require.NoError(t, err)

	var wg conc.WaitGroup
	var canceled []store.BulkCancelResult
	var cancelErr error
	wg.Go(func() { canceled, cancelErr = set.st.BulkCancelRuns(set.ctx, []string{running}, time.Now(), "test") })
	waitForLockWaiter(set.ctx, t)

	require.NoError(t, store.New(holder).UpdateRunStatus(set.ctx, running, domain.RunStateRunning, domain.RunStateQueued,
		map[string]any{"attempt": 2}))
	_, err = holder.Exec(set.ctx, `
		WITH moved AS (
			UPDATE runs r SET state = 'running', started_at = now() WHERE r.id = $1
			RETURNING old.state AS from_state, r.*
		)`+store.RunClaimEffects("interval '30 seconds'")+`
		SELECT 1`, running)
	require.NoError(t, err)
	_, err = holder.Exec(set.ctx, `
		INSERT INTO run_parked (run_id, project_id, definition_id, concurrency_key, ready_generation,
		                        priority, run_created_at, queue_name, payload)
		SELECT id, project_id, definition_id, '', ready_generation, priority, created_at, $2, $3
		FROM runs WHERE id = $1`, parked[0], queueName, payload)
	require.NoError(t, err)
	require.NoError(t, holder.Commit(set.ctx))
	wg.Wait()
	require.NoError(t, cancelErr)
	require.Len(t, canceled, 1)

	assert.Zero(t, set.active(t), "the canceled run keeps no slot")
	waiting, released := set.parkedRuns(t)
	assert.Empty(t, waiting, "the freed slot releases the run that waited for it")
	assert.Equal(t, parked, released)
	assert.Equal(t, parked, claimedIDs(set.claimAll(t)), "the job runs at its full limit again")
	assert.Equal(t, 1, set.active(t))
}
