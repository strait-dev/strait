//go:build integration

package queue_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"
)

// TestQueueWaitCountsFromWhenARunIsReady holds both queue age metrics to the time a run could have
// been claimed. Counted from its creation, a delayed run, a retry or a run of a job at its limit
// looks late as soon as it is ready, and raises the queue age alert with nothing wrong.
func TestQueueWaitCountsFromWhenARunIsReady(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	st := mustStore(t)
	const slack = 60.0

	for _, tc := range []struct {
		name string
		// set changes the queued run, which was created two hours ago.
		set string
		// park is the released_at of the run's park, with "none" for a run that is not parked.
		park      string
		wantWait  float64
		wantReady bool
	}{
		{name: "queued since an hour", set: "queued_at = now() - interval '1 hour'", park: "none", wantWait: 3600, wantReady: true},
		{name: "queued again just now", set: "queued_at = now()", park: "none", wantWait: 0, wantReady: true},
		{
			name: "due ten minutes ago", set: "queued_at = now() - interval '1 hour', next_retry_at = now() - interval '10 minutes'",
			park: "none", wantWait: 600, wantReady: true,
		},
		{name: "not due yet", set: "queued_at = now() - interval '1 hour', next_retry_at = now() + interval '1 hour'", park: "none"},
		{name: "held by its job's limit", set: "queued_at = now() - interval '1 hour'", park: "NULL"},
		{
			name: "given room five minutes ago", set: "queued_at = now() - interval '1 hour'",
			park: "now() - interval '5 minutes'", wantWait: 300, wantReady: true,
		},
	} {
		t.Run("OBS-105 "+tc.name, func(t *testing.T) {
			mustClean(t, ctx)
			job := mustCreateJob(t, ctx, st, testutil.ID("project-queue-wait"))
			q := mustPgQueQueue(t)
			run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
			require.NoError(t, q.Enqueue(ctx, run))
			_, err := testDB.Pool.Exec(ctx, "UPDATE runs SET created_at = now() - interval '2 hours', "+tc.set+" WHERE id = $1", run.ID)
			require.NoError(t, err)
			if tc.park != "none" {
				_, err = testDB.Pool.Exec(ctx, `
					INSERT INTO run_parked (run_id, project_id, definition_id, concurrency_key, ready_generation,
					                        priority, run_created_at, queue_name, payload, released_at)
					SELECT id, project_id, definition_id, '', ready_generation, priority, created_at, 'default', '{}', `+tc.park+`
					FROM runs WHERE id = $1`, run.ID)
				require.NoError(t, err)
			}

			var oldest float64
			require.NoError(t, testDB.Pool.QueryRow(ctx, queue.OldestReadyRunSQL).Scan(&oldest))
			assert.InDelta(t, tc.wantWait, oldest, slack, "age of the oldest ready run")
			if !tc.wantReady {
				assert.Zero(t, oldest)
				return
			}

			var claimed []domain.JobRun
			require.Eventually(t, func() bool {
				claimed, err = q.DequeueN(ctx, 1)
				require.NoError(t, err)
				return len(claimed) == 1
			}, 10*time.Second, 20*time.Millisecond)
			assert.InDelta(t, tc.wantWait, claimed[0].QueueWait.Seconds(), slack, "wait of the claimed run")
			assert.Positive(t, claimed[0].QueueWait)
		})
	}
}
