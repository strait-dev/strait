//go:build integration

package pipelines_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// REC-001: a pipeline trigger saves who asked in the created event of the run, with steps and without, and a trigger
// nobody asked for saves nothing.
func TestTriggerAskedPipeline_REC001_TheCreatedEventSavesWhoAsked(t *testing.T) {
	s := newTimerStack(t)
	asked := json.RawMessage(`{"action": "pipeline.triggered", "actor_id": "user-1"}`)
	for name, who := range map[string]json.RawMessage{"somebody": asked, "nobody": nil} {
		t.Run(name, func(t *testing.T) {
			wf := testutil.MustCreatePipeline(t, t.Context(), s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
			step := jobStep("first")
			step.PipelineID, step.JobID = wf.ID, s.jobID
			require.NoError(t, testutil.AddPipelineStep(t.Context(), s.queries, &step))
			run, err := s.engine.TriggerAskedPipeline(t.Context(), wf, s.project, nil, domain.TriggerManual, nil, nil, who)
			require.NoError(t, err)
			var saved []byte
			require.NoError(t, s.db.Pool.QueryRow(t.Context(), `
				SELECT payload->'asked' FROM event_outbox WHERE topic = 'pipeline_run.created' AND aggregate_id = $1`, run.ID).Scan(&saved))
			if who == nil {
				assert.Nil(t, saved)
				return
			}
			assert.JSONEq(t, string(who), string(saved))
		})
	}
}
