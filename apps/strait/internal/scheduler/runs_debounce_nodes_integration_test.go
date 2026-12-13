//go:build integration

package scheduler_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/scheduler"
	"strait/internal/testutil"
)

func TestIntegration_RunsDebounceFireOnTwoNodes(t *testing.T) {
	t.Run("RUNS-049 two nodes polling one due debounce row create one run and consume the row", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		st := intTestStore(t)
		intTestClean(t, ctx)
		q := intTestQueue(t)
		pool := getTestDB(t).Pool

		job := intCreateJob(t, ctx, st, testutil.ID("proj-runs-049"))
		for i := range 5 {
			require.NoError(t, st.UpsertDebouncePending(ctx, &domain.DebouncePending{
				JobID:       job.ID,
				ProjectID:   job.ProjectID,
				DebounceKey: "node-race-" + string(rune('a'+i)),
				Payload:     json.RawMessage(`{"n":1}`),
				TriggeredBy: "api",
				FireAt:      time.Now().UTC().Add(-time.Minute),
			}))
		}

		var wg conc.WaitGroup
		for range 2 {
			poller := scheduler.NewDebouncePoller(st, q, 20*time.Millisecond)
			wg.Go(func() { poller.Job().Run(ctx) })
		}

		require.Eventually(t, func() bool {
			var pending int
			return pool.QueryRow(ctx, `SELECT count(*) FROM debounce_pending WHERE job_id = $1`, job.ID).Scan(&pending) == nil && pending == 0
		}, 15*time.Second, 50*time.Millisecond, "every pending row is consumed")
		time.Sleep(300 * time.Millisecond)
		cancel()
		wg.Wait()

		var runs, distinct int
		require.NoError(t, pool.QueryRow(context.Background(),
			`SELECT count(*), count(DISTINCT idempotency_key) FROM runs WHERE definition_id = $1`, job.ID).Scan(&runs, &distinct))
		assert.Equal(t, 5, runs, "one run per pending row, however many nodes poll")
		assert.Equal(t, 5, distinct)
	})
}
