//go:build integration

package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// A new cron replaces the next fire of the old one: the schedule fires at the new times only.
func TestTRIG007_NewCronReplacesTheNextFire(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	next := func(t *testing.T) time.Time {
		t.Helper()
		var at time.Time
		require.NoError(t, f.pool.QueryRow(ctx, `SELECT next_fire_at FROM schedules WHERE target_id = $1`, f.job.ID).Scan(&at))
		return at.UTC()
	}

	f.lead(t, ctx)
	require.Equal(t, 1, f.activeRuns(t, ctx))
	oldFire := next(t)
	require.Less(t, time.Until(oldFire), 2*time.Minute, "the old cron fires every minute")

	job, err := f.st.GetJob(ctx, f.job.ID)
	require.NoError(t, err)
	inTwoDays := time.Now().UTC().Add(48 * time.Hour)
	job.Cron = inTwoDays.Format("4 15 2 1 *")
	require.NoError(t, f.st.UpdateJob(ctx, testutil.AccessProjectScope(job.ProjectID), job))
	fireDue(t, f.scheduler(ctx, f.pq, time.Now()))

	assert.Equal(t, inTwoDays.Truncate(time.Minute), next(t))
	assert.Equal(t, 1, f.count(t, ctx, `SELECT count(*) FROM schedules WHERE target_id = $1`, f.job.ID))

	// A leader pass at the time of the old fire starts nothing.
	fireDue(t, f.scheduler(ctx, f.pq, oldFire.Add(time.Second)))
	assert.Equal(t, 1, f.activeRuns(t, ctx))
	assert.Equal(t, inTwoDays.Truncate(time.Minute), next(t))
}
