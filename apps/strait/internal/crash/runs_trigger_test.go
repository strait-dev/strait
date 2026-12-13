//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

// runsReadyState is one run beside what the queue holds for it.
type runsReadyState struct {
	ID    string
	State string
	// Markers counts the ready-event records of the run's current generation,
	// and Events the PgQue events that name the run.
	Markers int
	Events  int
}

// runsReadyEvents reads every run of the stack's project with its ready event,
// and counts the PgQue events and ready-event records that name no run row. It
// reads the PgQue event tables, so a record without its event shows.
func runsReadyEvents(ctx context.Context, s *Stack) ([]runsReadyState, int, error) {
	rows, err := s.DB.Query(ctx, `SELECT queue_data_pfx FROM pgque.queue`)
	if err != nil {
		return nil, 0, fmt.Errorf("read queues: %w", err)
	}
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, 0, fmt.Errorf("read queues: %w", err)
	}

	events := make(map[string]int)
	for _, table := range tables {
		rows, err := s.DB.Query(ctx, `SELECT substring(ev_data from '"run_id":"([^"]+)"') FROM `+table+
			` WHERE ev_type = 'run.ready'`)
		if err != nil {
			return nil, 0, fmt.Errorf("read events of %s: %w", table, err)
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return nil, 0, fmt.Errorf("read events of %s: %w", table, err)
		}
		for _, id := range ids {
			events[id]++
		}
	}

	rows, err = s.DB.Query(ctx, `
		SELECT r.id::text, r.state,
		       (SELECT count(*) FROM strait_pgque_ready_events e
		        WHERE e.run_id = r.id AND e.ready_generation = r.ready_generation)::int
		FROM runs r
		WHERE r.project_id = $1
		ORDER BY r.created_at, r.id`, s.ProjectID())
	if err != nil {
		return nil, 0, fmt.Errorf("read runs: %w", err)
	}
	runs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (runsReadyState, error) {
		var run runsReadyState
		err := row.Scan(&run.ID, &run.State, &run.Markers)
		return run, err
	})
	if err != nil {
		return nil, 0, fmt.Errorf("read runs: %w", err)
	}

	var orphans int
	if err := s.DB.QueryRow(ctx, `
		SELECT count(*) FROM strait_pgque_ready_events e
		WHERE NOT EXISTS (SELECT 1 FROM runs r WHERE r.id = e.run_id)`).Scan(&orphans); err != nil {
		return nil, 0, fmt.Errorf("count records without a run: %w", err)
	}
	for i := range runs {
		runs[i].Events = events[runs[i].ID]
		delete(events, runs[i].ID)
	}
	// The stack has one project, so an event left over names no run.
	for _, n := range events {
		orphans += n
	}
	return runs, orphans, nil
}

// TestJobRunsTriggerKilledAfterCommit kills the API after the trigger's
// transaction committed and before it answered. No worker runs at the kill, so
// the run and its ready event are read as the trigger left them.
func TestJobRunsTriggerKilledAfterCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()

	s := Start(t, Config{})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "committed-then-killed"})
	require.NoError(t, err)
	api := s.Process("api")
	workers := []*Process{s.Process("worker-1"), s.Process("worker-2")}
	for _, w := range workers {
		require.NoError(t, w.Kill())
	}
	api.SetEnv(crashpoint.EnvVar, string(crashpoint.APIAfterIdempotencyCommit))
	require.NoError(t, api.Restart(ctx))

	const key = "committed-1"
	res, err := s.TriggerOnce(ctx, jobID, key)
	require.Error(t, err, "the API answered %+v instead of dying", res)
	wctx, wcancel := context.WithTimeout(ctx, 30*time.Second)
	require.NoError(t, waitExit(wctx, api))
	wcancel()
	require.Equal(t, 1, api.CrashpointHits()[crashpoint.APIAfterIdempotencyCommit])

	committed, orphans, err := runsReadyEvents(ctx, s)
	require.NoError(t, err)

	api.UnsetEnv(crashpoint.EnvVar)
	require.NoError(t, api.Start(ctx))
	for _, w := range workers {
		require.NoError(t, w.Start(ctx))
	}

	t.Run("RUNS-018 a trigger killed after its commit leaves one run with its ready event, and the run starts once", func(t *testing.T) {
		require.Len(t, committed, 1, "runs left by the killed trigger")
		runID := committed[0].ID
		assert.Equal(t, runsReadyState{ID: runID, State: string(domain.RunStateQueued), Markers: 1, Events: 1}, committed[0])
		assert.Zero(t, orphans, "ready events without a run")

		rep, err := s.WaitFinished(ctx, map[string]string{key: runID}, recoveryBound)
		require.NoError(t, err)
		assert.Equal(t, 1, rep.ByStatus[domain.RunStateCompleted], rep.String())
		assert.Empty(t, rep.Problems(), rep.String())
		assert.Len(t, s.Endpoint.CallsFor(runID), 1, "calls of the run")
	})
}
