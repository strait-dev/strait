//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAllEngineProcessesKilled kills every strait process at once, several
// times, while runs are queued and in flight, and checks that each unfinished
// run resumes after the restart.
func TestAllEngineProcessesKilled(t *testing.T) {
	const rounds = 3
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	s := Start(t, Config{
		// The endpoint is slow so a backlog builds and calls are in flight
		// when every process dies.
		Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 400 * time.Millisecond},
		Env:      map[string]string{"WORKER_CONCURRENCY": "4"},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "all-killed"})
	require.NoError(t, err)

	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 40})
	unfinishedAtKill := make([]int, 0, rounds)
	for range rounds {
		time.Sleep(2 * time.Second)
		runs, err := s.Runs(ctx)
		require.NoError(t, err)
		open := 0
		for _, r := range runs {
			if !r.Status.IsFinal() {
				open++
			}
		}
		unfinishedAtKill = append(unfinishedAtKill, open)
		require.NoError(t, KillAll(ctx, s.Processes()))
	}
	accepted, failed := load.Stop()
	if len(failed) > 0 {
		t.Logf("DUR-079 finding: %d trigger keys never got a run ID: %v", len(failed), failed)
	}

	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	t.Logf("unfinished runs at each kill: %v", unfinishedAtKill)
	t.Logf("runs: %s", rep)

	t.Run("DUR-052 every unfinished run resumes after all engine processes are killed", func(t *testing.T) {
		for i, n := range unfinishedAtKill {
			require.Positive(t, n, "round %d killed the processes with no unfinished run", i+1)
		}
		assert.Empty(t, rep.Problems(), rep.String())
		assert.Equal(t, rep.Created, rep.Finished, rep.String())
	})
}

// TestScheduleMissedDuringOutage kills every scheduler across several fire times
// of an every-minute schedule and checks that the restart starts one run for the
// latest of them and then fires normally.
func TestScheduleMissedDuringOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	workers := []*Process{s.Process("worker-1"), s.Process("worker-2")}

	// Create the schedule early in a minute, so the workers die before its
	// first fire time.
	created := time.Now().Truncate(time.Minute).Add(time.Minute)
	time.Sleep(time.Until(created) + 2*time.Second)
	jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "cron-outage"}, JobOptions{
		Fields: map[string]any{"cron": "* * * * *"},
	})
	require.NoError(t, err)
	for _, worker := range workers {
		require.NoError(t, worker.Kill())
	}

	// Two fire times pass. Restart well after the second one, so its run counts
	// as a catch-up and the third is still ahead.
	latestMissed := created.Add(2 * time.Minute)
	time.Sleep(time.Until(latestMissed) + 25*time.Second)
	for _, worker := range workers {
		require.NoError(t, worker.Start(ctx))
	}

	type scheduled struct{ scheduledAt, catchUp string }
	scheduledRuns := func() []scheduled {
		rows, err := s.DB.Query(ctx, `
			SELECT COALESCE(metadata->>'_scheduled_at', ''), COALESCE(metadata->>'_catch_up', '')
			FROM runs WHERE project_id = $1 AND definition_id = $2
			ORDER BY created_at, id`, s.ProjectID(), jobID)
		require.NoError(t, err)
		defer rows.Close()
		var out []scheduled
		for rows.Next() {
			var r scheduled
			require.NoError(t, rows.Scan(&r.scheduledAt, &r.catchUp))
			out = append(out, r)
		}
		require.NoError(t, rows.Err())
		return out
	}

	// Both workers have loaded the schedule well before the next fire time.
	time.Sleep(10 * time.Second)
	afterRestart := scheduledRuns()
	time.Sleep(time.Until(latestMissed.Add(time.Minute)) + 10*time.Second)
	afterNextFire := scheduledRuns()

	_, err = s.DB.Exec(ctx, `UPDATE jobs SET cron = NULL WHERE id = $1`, jobID)
	require.NoError(t, err)

	t.Run("DUR-058 one run stands for the latest missed time, then the schedule goes on", func(t *testing.T) {
		missed := scheduled{scheduledAt: latestMissed.UTC().Format(time.RFC3339), catchUp: "true"}
		assert.Equal(t, []scheduled{missed}, afterRestart)
		assert.Equal(t, []scheduled{
			missed,
			{scheduledAt: latestMissed.Add(time.Minute).UTC().Format(time.RFC3339)},
		}, afterNextFire)
	})
}
