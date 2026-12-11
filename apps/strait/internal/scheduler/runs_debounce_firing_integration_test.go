//go:build integration

package scheduler_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIntegration_RunsDebounceTriggerWhileFiring(t *testing.T) {
	t.Run("RUNS-045 a trigger that arrives while its slot fires starts the next window", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		st := intTestStore(t)
		intTestClean(t, ctx)
		q := intTestQueue(t)
		job := intCreateJob(t, ctx, st, testutil.ID("proj-debounce-firing"))

		trigger := func(n int, fireAt time.Time) error {
			return st.UpsertDebouncePending(ctx, &domain.DebouncePending{
				JobID: job.ID, ProjectID: job.ProjectID, DebounceKey: "firing",
				Payload: json.RawMessage(fmt.Sprintf(`{"n":%d}`, n)), TriggeredBy: "api", FireAt: fireAt,
			})
		}
		require.NoError(t, trigger(1, time.Now().UTC().Add(-time.Minute)))

		// A connection outside the pool holds the poller inside its run insert
		// and watches it, so the poller cannot starve the test of connections.
		observer, err := pgx.Connect(ctx, getTestDB(t).ConnStr)
		require.NoError(t, err)
		t.Cleanup(func() { _ = observer.Close(context.Background()) })
		const gate = 726401
		for _, statement := range []string{
			fmt.Sprintf(`SELECT pg_advisory_lock(%d)`, gate),
			fmt.Sprintf(`CREATE OR REPLACE FUNCTION test_hold_debounce_run() RETURNS trigger LANGUAGE plpgsql
				AS $$ BEGIN PERFORM pg_advisory_xact_lock_shared(%d); RETURN NEW; END $$`, gate),
			fmt.Sprintf(`CREATE TRIGGER test_hold_debounce_run BEFORE INSERT ON runs FOR EACH ROW
				WHEN (NEW.definition_id = '%s') EXECUTE FUNCTION test_hold_debounce_run()`, job.ID),
		} {
			_, err = observer.Exec(ctx, statement)
			require.NoError(t, err)
		}
		t.Cleanup(func() {
			_, err := getTestDB(t).Pool.Exec(context.Background(), `DROP TRIGGER IF EXISTS test_hold_debounce_run ON runs`)
			assert.NoError(t, err)
		})
		count := func(query string, args ...any) int {
			var n int
			require.NoError(t, observer.QueryRow(ctx, query, args...).Scan(&n))
			return n
		}

		pollCtx, stop := context.WithCancel(ctx)
		var wg conc.WaitGroup
		defer wg.Wait()
		defer stop()
		poller := scheduler.NewDebouncePoller(st, q, 20*time.Millisecond)
		wg.Go(func() { poller.Job().Run(pollCtx) })
		require.Eventually(t, func() bool {
			return count(`SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND objid = $1::oid`, gate) == 1
		}, 15*time.Second, 10*time.Millisecond, "the poller is inside its run insert")

		second := make(chan error, 1)
		wg.Go(func() { second <- trigger(2, time.Now().UTC().Add(time.Hour)) })
		// The second trigger has either been written or is waiting for the firing.
		require.Eventually(t, func() bool {
			return len(second) == 1 || count(`SELECT count(*) FROM pg_stat_activity
				WHERE wait_event_type = 'Lock' AND query LIKE '%INSERT INTO debounce_pending%'`) == 1
		}, 15*time.Second, 10*time.Millisecond)

		_, err = observer.Exec(ctx, fmt.Sprintf(`SELECT pg_advisory_unlock(%d)`, gate))
		require.NoError(t, err)
		require.NoError(t, <-second)
		require.Eventually(t, func() bool {
			return count(`SELECT count(*) FROM runs WHERE definition_id = $1`, job.ID) == 1
		}, 15*time.Second, 10*time.Millisecond)

		// End the second trigger's window.
		_, err = observer.Exec(ctx, `UPDATE debounce_pending SET fire_at = NOW() - INTERVAL '1 second' WHERE job_id = $1`, job.ID)
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return count(`SELECT count(*) FROM debounce_pending WHERE job_id = $1`, job.ID) == 0
		}, 15*time.Second, 10*time.Millisecond)

		rows, err := observer.Query(ctx, `SELECT (payload->>'n')::int FROM runs WHERE definition_id = $1 ORDER BY 1`, job.ID)
		require.NoError(t, err)
		payloads, err := pgx.CollectRows(rows, pgx.RowTo[int])
		require.NoError(t, err)
		assert.Equal(t, []int{1, 2}, payloads, "each window starts its own run")
	})
}
