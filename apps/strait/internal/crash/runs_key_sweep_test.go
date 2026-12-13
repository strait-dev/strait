//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestJobRunsSweptWhileRetrying kills the workers of a run that is mid-call.
// Their restart makes every sweep pass while the run waits for its retry, with
// the run and its ready events old enough for any age limit.
func TestJobRunsSweptWhileRetrying(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	gate := s.NewGate()
	held, err := s.CreateJobWith(ctx, JobSpec{Name: "held"}, JobOptions{EndpointURL: gate.URL()})
	require.NoError(t, err)
	quick, err := s.CreateJob(ctx, JobSpec{Name: "quick"})
	require.NoError(t, err)

	// recent finished inside the engine window and old finished past it.
	recent, err := sweepFinishedRun(ctx, s, quick, "runs-035-recent")
	require.NoError(t, err)
	old, err := sweepFinishedRun(ctx, s, quick, "runs-035-old")
	require.NoError(t, err)

	const key = "runs-035"
	gate.Hold()
	running, err := s.TriggerRun(ctx, held, key)
	require.NoError(t, err)
	_, err = gate.WaitCalls(ctx, 1)
	require.NoError(t, err)

	require.NoError(t, sweepShortestRetention(ctx, s))
	require.NoError(t, sweepAgeRun(ctx, s, recent, 2*24*time.Hour))
	require.NoError(t, sweepAgeRun(ctx, s, old, 8*24*time.Hour))
	// The held run keeps its start time: only its creation and its ready
	// events are old, which no sweep may read as a reason to delete them.
	_, err = s.DB.Exec(ctx, `UPDATE runs SET created_at = created_at - interval '30 days' WHERE id = $1`, running)
	require.NoError(t, err)
	_, err = s.DB.Exec(ctx,
		`UPDATE strait_pgque_ready_events SET emitted_at = emitted_at - interval '30 days' WHERE run_id = $1`, running)
	require.NoError(t, err)
	// A row of no run, past the engine window, shows the engine sweep ran.
	orphan := uuid.NewString()
	_, err = s.DB.Exec(ctx, `INSERT INTO strait_pgque_ready_events (run_id, ready_generation, emitted_at)
		VALUES ($1, 1, now() - interval '8 days')`, orphan)
	require.NoError(t, err)

	require.NoError(t, KillAll(ctx, []*Process{s.Process("worker-1"), s.Process("worker-2")}))
	require.NoError(t, sweepWaitGone(ctx, s, `SELECT count(*) FROM runs WHERE id = ANY($1::uuid[])`, []string{recent, old}))
	require.NoError(t, sweepWaitGone(ctx, s,
		`SELECT count(*) FROM strait_pgque_ready_events WHERE run_id = ANY($1::uuid[])`, []string{old, orphan}))

	t.Run("RUNS-035 a run being retried keeps its row and its key through every sweep", func(t *testing.T) {
		require.NoError(t, sweepForgetResponses(ctx, s, 3), "the sweeps left every stored response")
		res, err := s.TriggerOnce(ctx, held, key)
		require.NoError(t, err)
		assert.Equal(t, http.StatusOK, res.Status)
		assert.Equal(t, running, res.RunID)
		markers, err := sweepCountRows(ctx, s, `SELECT count(*) FROM strait_pgque_ready_events WHERE run_id = $1`, running)
		require.NoError(t, err)
		assert.Positive(t, markers, "the sweep took the ready events of a live run")
	})
	t.Run("RUNS-035 a deleted run keeps its ready-event rows for the engine window", func(t *testing.T) {
		markers, err := sweepCountRows(ctx, s, `SELECT count(*) FROM strait_pgque_ready_events WHERE run_id = $1`, recent)
		require.NoError(t, err)
		assert.Positive(t, markers)
	})
	t.Run("RUNS-035 the retried run finishes once", func(t *testing.T) {
		gate.Release()
		status, err := s.WaitRunStatus(ctx, running, isTerminal)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, status)
		runs, err := s.JobRuns(ctx, held)
		require.NoError(t, err)
		assert.Len(t, runs, 1, "the key made another run: %+v", runs)
		assert.Equal(t, 1, s.Endpoint.Effects()[running])
	})
}
