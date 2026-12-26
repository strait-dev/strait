//go:build crash

//nolint:paralleltest // crash tests each run a whole stack, one at a time
package crash

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTriggerWindowsFollowTheDatabaseClock moves the clock of the API past a window that looks back
// over stored runs. A run is stamped by the database, so the window has to be counted there too: a
// process that is ahead otherwise sees no recent run at all.
func TestTriggerWindowsFollowTheDatabaseClock(t *testing.T) {
	const window = 5 * time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	s, clocks := clockStack(ctx, t)
	job := func(t *testing.T, name string, fields map[string]any) string {
		t.Helper()
		id, err := s.CreateJobWith(ctx, JobSpec{Name: name}, JobOptions{Fields: fields})
		require.NoError(t, err)
		return id
	}
	trigger := func(jobID string) int {
		// Without a key, so only the window of the job decides.
		status, err := s.post(ctx, "/v2/jobs/"+jobID+"/trigger", "", map[string]any{"payload": map[string]any{"same": true}}, nil)
		if status == 0 {
			require.NoError(t, err)
		}
		return status
	}
	runs := func(t *testing.T, jobID string) int {
		t.Helper()
		var n int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*)::int FROM runs WHERE definition_id = $1`, jobID).Scan(&n))
		return n
	}

	t.Run("RUNS-494 a rate limit admits no more on an API clock ahead by its window", func(t *testing.T) {
		id := job(t, "window-rate", map[string]any{"rate_limit_max": 1, "rate_limit_window_secs": int(window.Seconds())})
		require.Less(t, trigger(id), http.StatusMultipleChoices)
		require.Equal(t, http.StatusTooManyRequests, trigger(id), "the limit holds on a clock that is on time")
		defer setClocks(t, clocks, map[string]time.Duration{"api": 2 * window})()

		assert.Equal(t, http.StatusTooManyRequests, trigger(id))
		assert.Equal(t, 1, runs(t, id))
	})

	t.Run("RUNS-495 a repeated payload starts no second run on an API clock ahead by the dedup window", func(t *testing.T) {
		id := job(t, "window-dedup", map[string]any{"dedup_window_secs": int(window.Seconds())})
		require.Less(t, trigger(id), http.StatusMultipleChoices)
		require.Less(t, trigger(id), http.StatusMultipleChoices)
		require.Equal(t, 1, runs(t, id), "the window holds on a clock that is on time")
		defer setClocks(t, clocks, map[string]time.Duration{"api": 2 * window})()

		require.Less(t, trigger(id), http.StatusMultipleChoices)
		assert.Equal(t, 1, runs(t, id))
	})
}
