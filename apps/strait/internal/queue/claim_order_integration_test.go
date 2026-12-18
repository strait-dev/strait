//go:build integration

package queue_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// The runs are written out of order in both priority and age, so an order by either one alone, by id
// or by arrival does not pass.
func TestClaimOrder(t *testing.T) {
	set := newLimitedRunSet(t, testutil.ID("project-claim-order"))
	enqueue := func(priority int, age time.Duration) string {
		t.Helper()
		run := &domain.JobRun{ID: newID(), JobID: set.job.ID, ProjectID: set.job.ProjectID, Priority: priority}
		require.NoError(t, set.q.Enqueue(set.ctx, run))
		_, err := testDB.Pool.Exec(set.ctx,
			`UPDATE runs SET created_at = now() - $2::interval, queued_at = now() - $2::interval WHERE id = $1`, run.ID, age)
		require.NoError(t, err)
		return run.ID
	}
	middleNew := enqueue(5, time.Minute)
	lowOldest := enqueue(0, time.Hour)
	highNew := enqueue(10, time.Second)
	middleOld := enqueue(5, 10*time.Minute)
	highOld := enqueue(10, 2*time.Minute)
	lowNew := enqueue(0, time.Second)
	middle := enqueue(5, 5*time.Minute)
	want := []string{highOld, highNew, middleOld, middle, middleNew, lowOldest, lowNew}

	t.Run("RUNS-188 one claim returns the highest priority first and the oldest first inside it", func(t *testing.T) {
		claimed := set.claim(t, len(want))

		got := make([]string, len(claimed))
		for i := range claimed {
			got[i] = claimed[i].ID
		}
		assert.Equal(t, want, got)
	})
}
