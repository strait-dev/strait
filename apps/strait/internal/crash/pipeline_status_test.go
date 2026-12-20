//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestPipelineStatusSurvivesACrash kills every process while the write that
// completes a pipeline run is committing: any of them can progress a pipeline. What follows from the change must come
// from the committed event alone.
func TestPipelineStatusSurvivesACrash(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	s := startRelayStack(t, nil)

	t.Run("PIPE-191 the webhook and the live update arrive although the process that completed the run died with the commit", func(t *testing.T) {
		pipeline, err := s.CreatePipeline(ctx, PipelineSpec{Name: "status-crash"})
		require.NoError(t, err)
		listener, err := s.ListenToPipelines(ctx)
		require.NoError(t, err)
		gate := s.holdAt(ctx, t, AtPipelineStatusWrite(domain.WfStatusCompleted))
		runID, err := s.TriggerPipeline(ctx, pipeline.ID, uuid.NewString())
		require.NoError(t, err)
		backend, err := gate.WaitHeld(ctx)
		require.NoError(t, err)

		for _, p := range []*Process{s.Process("api"), s.a, s.b} {
			require.NoError(t, p.Kill())
		}
		require.NoError(t, gate.Release(ctx))
		require.NoError(t, s.WaitBackendGone(ctx, backend))

		run, found, err := s.PipelineRun(ctx, runID)
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, domain.WfStatusCompleted, run.Status, "the change committed with no process alive")
		assert.Empty(t, listener.Received(runID))

		require.NoError(t, s.a.Start(ctx))

		require.NoError(t, listener.WaitReceived(ctx, runID, RelayFailoverBound))
		received := listener.Received(runID)
		require.Len(t, received, 1)
		var body struct {
			Status string `json:"status"`
		}
		require.NoError(t, json.Unmarshal([]byte(received[0]), &body))
		assert.Equal(t, "completed", body.Status)
		event, err := listener.StateEvent(ctx, runID, string(domain.WfStatusCompleted))
		require.NoError(t, err)
		require.NoError(t, listener.Feed.Wait(ctx, relayPollBound, []string{event}))
	})
}
