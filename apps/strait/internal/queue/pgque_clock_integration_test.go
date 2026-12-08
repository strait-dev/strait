//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPgQueEnqueueFollowsTheDatabaseClock pins DUR-095 for the state a run is
// created in. A process whose clock is an hour off decides, from its own clock,
// whether a run is due; the database clock decides, and the ready event follows
// the state the database gave the run: a due run is announced, a run scheduled
// ahead is not.
func TestPgQueEnqueueFollowsTheDatabaseClock(t *testing.T) {
	const skew = time.Hour

	readyEvents := func(t *testing.T, ctx context.Context, runID string) int {
		t.Helper()
		var count int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT count(*) FROM strait_pgque_ready_events WHERE run_id = $1`, runID).Scan(&count))
		return count
	}

	for name, tc := range map[string]struct {
		skew      time.Duration
		scheduled time.Duration
		want      domain.RunStateName
	}{
		"DUR-095 a due run is queued and announced when the process clock is an hour behind": {-skew, -2 * time.Second, domain.RunStateQueued},
		"DUR-095 a run scheduled ahead is held when the process clock is an hour ahead":      {skew, 30 * time.Minute, domain.RunStateScheduled},
	} {
		t.Run(name+" (one run)", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			mustClean(t, ctx)
			st := mustStore(t)
			q := mustPgQueQueue(t)
			job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-clock-one"))
			store.UseProcessClockForTest(t, func() time.Time { return time.Now().Add(tc.skew) })
			run := &domain.JobRun{
				ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Attempt: 1, TriggeredBy: domain.TriggerManual,
				ScheduledAt: new(time.Now().Add(tc.scheduled)),
			}

			require.NoError(t, q.Enqueue(ctx, run))

			state, _ := pgQueRunState(t, ctx, run.ID)
			assert.Equal(t, tc.want, state, "stored state")
			assert.Equal(t, tc.want, run.Status, "state the caller reads")
			wantEvents := 0
			if tc.want == domain.RunStateQueued {
				wantEvents = 1
			}
			assert.Equal(t, wantEvents, readyEvents(t, ctx, run.ID), "ready events")
			if tc.want == domain.RunStateQueued {
				require.NoError(t, q.ForceTick(ctx, "http"))
				claimed, err := q.DequeueN(ctx, 1)
				require.NoError(t, err)
				require.Len(t, claimed, 1)
				assert.Equal(t, run.ID, claimed[0].ID)
			}
		})

		t.Run(name+" (a batch)", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			mustClean(t, ctx)
			st := mustStore(t)
			q := mustPgQueQueue(t)
			job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-clock-batch"))
			store.UseProcessClockForTest(t, func() time.Time { return time.Now().Add(tc.skew) })
			runs := make([]*domain.JobRun, 3)
			for i := range runs {
				runs[i] = &domain.JobRun{
					ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Attempt: 1, TriggeredBy: domain.TriggerManual,
					ScheduledAt: new(time.Now().Add(tc.scheduled)),
				}
			}

			inserted, err := q.EnqueueBatch(ctx, runs)

			require.NoError(t, err)
			require.EqualValues(t, len(runs), inserted)
			wantEvents := 0
			if tc.want == domain.RunStateQueued {
				wantEvents = 1
			}
			for _, run := range runs {
				state, _ := pgQueRunState(t, ctx, run.ID)
				assert.Equal(t, tc.want, state, "stored state")
				assert.Equal(t, tc.want, run.Status, "state the caller reads")
				assert.Equal(t, wantEvents, readyEvents(t, ctx, run.ID), "ready events")
			}
		})
	}
}
