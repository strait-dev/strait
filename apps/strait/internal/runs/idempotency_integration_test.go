//go:build integration

package runs_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/runs"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestTriggerIdempotency(t *testing.T) {
	ctx := context.Background()

	t.Run("RUNS-020 the same key while the first run is running returns it and writes nothing", func(t *testing.T) {
		env := newIntegrationEnv(t)
		job := env.job(t, "proj-runs-020")
		first := env.trigger(t, job, "k")
		env.move(t, first.Run.ID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now().UTC()})
		outbox := env.count(t, `SELECT count(*) FROM event_outbox`)

		second := env.trigger(t, job, "k")

		assert.True(t, second.Existing)
		assert.Equal(t, first.Run.ID, second.Run.ID)
		assert.Equal(t, 1, env.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, job.ID))
		assert.Equal(t, outbox, env.count(t, `SELECT count(*) FROM event_outbox`), "no second state event")
	})

	for _, end := range []domain.RunStateName{domain.RunStateDeadLetter, domain.RunStateCanceled} {
		t.Run("RUNS-022 the same key after "+string(end)+" returns that run", func(t *testing.T) {
			env := newIntegrationEnv(t)
			job := env.job(t, "proj-runs-022")
			first := env.trigger(t, job, "k")
			env.finish(t, first.Run.ID, end)

			second := env.trigger(t, job, "k")

			assert.True(t, second.Existing)
			assert.Equal(t, first.Run.ID, second.Run.ID)
			assert.Equal(t, end, second.Run.Status)
		})
	}

	t.Run("REST-068 a key of a completed run returns it inside 24 hours and starts a new run after", func(t *testing.T) {
		env := newIntegrationEnv(t)
		job := env.job(t, "proj-rest-068")
		first := env.trigger(t, job, "k")
		env.finish(t, first.Run.ID, domain.RunStateCompleted)

		assert.Equal(t, first.Run.ID, env.trigger(t, job, "k").Run.ID)

		_, err := env.db.Pool.Exec(ctx, `UPDATE trigger_keys SET expires_at = now() - interval '1 second'`)
		require.NoError(t, err)
		later := env.trigger(t, job, "k")
		assert.False(t, later.Existing)
		assert.NotEqual(t, first.Run.ID, later.Run.ID)
	})

	for _, state := range []domain.RunStateName{domain.RunStatePaused, domain.RunStateExpired} {
		t.Run("RUNS-022 the key of a "+string(state)+" run holds past the window and through the sweep", func(t *testing.T) {
			env := newIntegrationEnv(t)
			job := env.job(t, "proj-runs-022-"+string(state))
			first := env.trigger(t, job, "k")
			if state == domain.RunStatePaused {
				env.move(t, first.Run.ID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now().UTC()})
				env.move(t, first.Run.ID, domain.RunStateRunning, state, nil)
			} else {
				env.move(t, first.Run.ID, domain.RunStateQueued, state, map[string]any{"finished_at": time.Now().UTC()})
			}
			_, err := env.db.Pool.Exec(ctx, `UPDATE trigger_keys SET expires_at = now() - interval '1 second' WHERE run_id = $1::uuid`, first.Run.ID)
			require.NoError(t, err)

			_, err = env.store.DeleteExpiredIdempotencyEntries(ctx, 100)
			require.NoError(t, err)
			assert.Equal(t, 1, env.count(t, `SELECT count(*) FROM trigger_keys WHERE run_id = $1::uuid`, first.Run.ID), "the sweep keeps the key")
			second := env.trigger(t, job, "k")

			assert.True(t, second.Existing)
			assert.Equal(t, first.Run.ID, second.Run.ID)
			assert.Equal(t, 1, env.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, job.ID))
		})
	}

	t.Run("RUNS-034 a key the sweep deleted is free for a new run", func(t *testing.T) {
		env := newIntegrationEnv(t)
		job := env.job(t, "proj-runs-034")
		first := env.trigger(t, job, "k")
		env.finish(t, first.Run.ID, domain.RunStateCompleted)
		_, err := env.db.Pool.Exec(ctx,
			`UPDATE trigger_keys SET expires_at = now() - interval '1 second' WHERE run_id = $1::uuid`, first.Run.ID)
		require.NoError(t, err)

		_, err = env.store.SweepExpiredKeys(ctx, store.NewSystemScope("key_sweep"))
		require.NoError(t, err)
		require.Zero(t, env.count(t, `SELECT count(*) FROM trigger_keys WHERE scope_id = $1::uuid`, job.ID))

		second := env.trigger(t, job, "k")

		assert.False(t, second.Existing)
		assert.NotEqual(t, first.Run.ID, second.Run.ID)
		assert.Equal(t, 1, env.count(t,
			`SELECT count(*) FROM trigger_keys WHERE scope_id = $1::uuid AND key = 'k' AND run_id = $2::uuid`,
			job.ID, second.Run.ID))
	})

	t.Run("SEC-065 the same key with a different body replays the first run and ignores the body", func(t *testing.T) {
		env := newIntegrationEnv(t)
		job := env.job(t, "proj-sec-065")
		first := env.trigger(t, job, "k")

		run := testutil.BuildRun(job, &testutil.RunOpts{IdempotencyKey: testutil.Ptr("k"), Payload: []byte(`{"amount":999}`)})
		got, err := env.service.Trigger(ctx, runs.TriggerRequest{Run: run, Job: job})

		require.NoError(t, err)
		assert.True(t, got.Existing)
		assert.Equal(t, first.Run.ID, got.Run.ID)
		assert.NotContains(t, string(got.Run.Payload), "999")
		assert.True(t, json.Valid(got.Run.Payload))
	})

	t.Run("RUNS-027 a key claimed by a trigger that rolls back stays free", func(t *testing.T) {
		env := newIntegrationEnv(t)
		job := env.job(t, "proj-runs-027")
		rollback := errors.New("rollback")

		var wg conc.WaitGroup
		results := make(chan runs.TriggerResult, 1)
		failures := make(chan error, 1)
		err := env.store.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
			run := testutil.BuildRun(job, &testutil.RunOpts{IdempotencyKey: testutil.Ptr("k")})
			if _, err := env.service.Trigger(txCtx, runs.TriggerRequest{Run: run, Tx: tx}); err != nil {
				return err
			}
			// A second trigger waits for the first one to end.
			wg.Go(func() {
				late := testutil.BuildRun(job, &testutil.RunOpts{IdempotencyKey: testutil.Ptr("k")})
				got, err := env.service.Trigger(ctx, runs.TriggerRequest{Run: late})
				failures <- err
				results <- got
			})
			select {
			case <-failures:
				require.Fail(t, "the second trigger did not wait for the first")
			case <-time.After(300 * time.Millisecond):
			}
			return rollback
		})
		require.ErrorIs(t, err, rollback)
		wg.Wait()

		require.NoError(t, <-failures)
		got := <-results
		assert.False(t, got.Existing, "the rolled back winner left no key behind")
		assert.Equal(t, 1, env.count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, job.ID))
		assert.Equal(t, 1, env.count(t, `SELECT count(*) FROM trigger_keys WHERE run_id = $1::uuid`, got.Run.ID))
	})

	t.Run("RUNS-052 a future scheduled_at stores a scheduled run", func(t *testing.T) {
		env := newIntegrationEnv(t)
		job := env.job(t, "proj-runs-052")
		at := time.Now().UTC().Add(time.Hour)
		run := testutil.BuildRun(job, &testutil.RunOpts{ScheduledAt: &at})

		got, err := env.service.Trigger(ctx, runs.TriggerRequest{Run: run, Job: job})

		require.NoError(t, err)
		stored, err := env.store.GetRun(ctx, got.Run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateScheduled, stored.Status)

		activated, err := env.queue.ActivateDueRuns(ctx, 100)
		require.NoError(t, err)
		assert.Zero(t, activated, "the run is not due yet")

		_, err = env.db.Pool.Exec(ctx, `UPDATE runs SET scheduled_at = now() - interval '1 second' WHERE id = $1`, got.Run.ID)
		require.NoError(t, err)
		activated, err = env.queue.ActivateDueRuns(ctx, 100)
		require.NoError(t, err)
		assert.EqualValues(t, 1, activated)
		stored, err = env.store.GetRun(ctx, got.Run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, stored.Status)
	})

	t.Run("a waiting run holds its key", func(t *testing.T) {
		env := newIntegrationEnv(t)
		job := env.job(t, "proj-waiting-key")
		waiting := testutil.BuildRun(job, &testutil.RunOpts{IdempotencyKey: testutil.Ptr("k")})
		waiting.Status = domain.RunStateWaiting
		_, err := env.service.Trigger(ctx, runs.TriggerRequest{Run: waiting, Job: job})
		require.NoError(t, err)

		second := env.trigger(t, job, "k")

		assert.True(t, second.Existing)
		assert.Equal(t, waiting.ID, second.Run.ID)
	})
}
