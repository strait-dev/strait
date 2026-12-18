//go:build integration

package store_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// The database decides when a debounced trigger is due, so its window counts on the database clock whatever the
// clock of the API node that took the trigger says.
func TestUpsertDebouncePending_TRIG142_TheWindowCountsOnTheDatabaseClock(t *testing.T) {
	ctx := t.Context()
	mustClean(t, ctx)
	q := mustStore(t)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-debounce-window"))

	for name, skew := range map[string]time.Duration{"an hour slow": -time.Hour, "an hour fast": time.Hour} {
		t.Run(name, func(t *testing.T) {
			pending := &domain.DebouncePending{
				JobID: job.ID, ProjectID: job.ProjectID, DebounceKey: name, Payload: []byte(`{}`),
				TriggeredBy: domain.TriggerDebounce, FireAt: time.Now().Add(skew), Window: 45 * time.Second,
			}
			for range 2 { // the insert, then the trigger that replaces it
				require.NoError(t, q.UpsertDebouncePending(ctx, pending))

				var stored time.Time
				var left float64
				require.NoError(t, testDB.Pool.QueryRow(ctx,
					`SELECT fire_at, extract(epoch FROM fire_at - now())::float8 FROM debounce_pending WHERE id = $1`, pending.ID).Scan(&stored, &left))
				assert.InDelta(t, 45, left, 5, "seconds until the trigger is due")
				assert.True(t, stored.Equal(pending.FireAt), "the caller learns the stored time")
			}
		})
	}
}
