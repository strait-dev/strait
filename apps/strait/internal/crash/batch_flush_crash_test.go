//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBatchFlushKilledBeforeCommit kills every engine process while one of them has taken the buffered
// items of a batch and is writing their run.
func TestBatchFlushKilledBeforeCommit(t *testing.T) {
	const items = 3
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()

	s := Start(t, Config{})
	jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "batched"}, JobOptions{
		Fields: map[string]any{"batch_window_secs": 3, "batch_max_size": 100},
	})
	require.NoError(t, err)
	gate, err := s.HoldRelayAt(ctx, RelayPoint{
		table: "runs", timing: "AFTER INSERT", level: triggerRowLevel,
		when: fmt.Sprintf("WHEN (NEW.definition_id = '%s')", uuid.MustParse(jobID)),
	})
	require.NoError(t, err)
	// state is how many items wait in the buffer and how many items the runs of the job carry.
	state := func(t *testing.T) (buffered, runs int) {
		t.Helper()
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT (SELECT count(*)::int FROM batch_buffer WHERE job_id = $1),
			       (SELECT count(*)::int FROM runs WHERE definition_id = $1)`, jobID).Scan(&buffered, &runs))
		return buffered, runs
	}

	for i := range items {
		status, err := s.post(ctx, "/v1/jobs/"+jobID+"/trigger", "", map[string]any{"payload": map[string]any{"item": i}}, nil)
		require.NoError(t, err)
		require.Less(t, status, http.StatusMultipleChoices)
	}
	buffered, runs := state(t)
	require.Equal(t, items, buffered)
	require.Zero(t, runs)

	backend, err := gate.WaitHeld(ctx)
	require.NoError(t, err)
	engines := []*Process{s.Process("engine-1"), s.Process("engine-2")}
	for _, engine := range engines {
		require.NoError(t, engine.Kill())
	}
	require.NoError(t, gate.Remove(ctx))
	require.NoError(t, s.WaitBackendGone(ctx, backend))

	t.Run("TRIG-092 a flush killed before its commit leaves every item buffered", func(t *testing.T) {
		buffered, runs := state(t)
		assert.Equal(t, items, buffered)
		assert.Zero(t, runs)
	})

	for _, engine := range engines {
		require.NoError(t, engine.Start(ctx))
	}

	t.Run("TRIG-092 the next flush puts every item in one run, which is called once", func(t *testing.T) {
		require.Eventually(t, func() bool { _, runs := state(t); return runs > 0 }, recoveryBound, 100*time.Millisecond)
		finished, err := s.WaitFinished(ctx, nil, recoveryBound)
		require.NoError(t, err)
		assert.Empty(t, finished.Problems(), finished.String())

		buffered, runs := state(t)
		assert.Zero(t, buffered)
		assert.Equal(t, 1, runs)
		var carried int
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT jsonb_array_length(payload -> 'items') FROM runs WHERE definition_id = $1`, jobID).Scan(&carried))
		assert.Equal(t, items, carried)
	})
}
