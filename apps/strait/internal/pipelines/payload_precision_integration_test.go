//go:build integration

package pipelines_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

func TestStepJobRunPayloadsKeepLargeIntegers(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-219 the job runs of a pipeline get the integers it was given", func(t *testing.T) {
		s := newTimerStack(t)
		wf := testutil.MustCreatePipeline(t, ctx, s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
		first := jobStep("first")
		first.Payload = json.RawMessage(`{"order":"{{items.0}}"}`)
		for _, step := range []domain.PipelineStep{first, jobStep("second", "first")} {
			step.PipelineID, step.JobID = wf.ID, s.jobID
			require.NoError(t, s.queries.CreatePipelineStep(ctx, &step))
		}
		require.NoError(t, s.queries.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))

		run, err := s.engine.TriggerPipeline(ctx, wf.ID, s.project,
			json.RawMessage(`{"items":[9007199254740993]}`), domain.TriggerManual, nil, nil)
		require.NoError(t, err)
		payload := func(ref string) string {
			var text string
			require.NoError(t, s.db.Pool.QueryRow(ctx,
				`SELECT payload::text FROM runs WHERE id = $1`, s.step(t, run.ID, ref).JobRunID).Scan(&text))
			return text
		}
		assert.JSONEq(t, `{"items":[9007199254740993],"order":9007199254740993}`, payload("first"))
		assert.Contains(t, payload("first"), `"order": 9007199254740993`)

		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "first"), domain.RunStateCompleted,
			json.RawMessage(`{"id":9007199254740995}`)))
		assert.Contains(t, payload("second"), `9007199254740993`)
		assert.Contains(t, payload("second"), `9007199254740995`)
	})
}
