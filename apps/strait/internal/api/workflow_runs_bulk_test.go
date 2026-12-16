package api

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestReplayOrderSortsByPipelineAndKeepsMissingSlots(t *testing.T) {
	t.Parallel()

	pipelines := map[string]string{
		"run-a":  "pip-2",
		"run-b":  "pip-1",
		"run-b2": "pip-1",
		"run-c":  "pip-2",
	}
	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			pipelineID, ok := pipelines[id]
			if !ok {
				return nil, store.ErrPipelineRunNotFound
			}
			return &domain.PipelineRun{
				ID: id, ProjectID: "project-1", PipelineID: pipelineID,
				PipelineVersion: 1, Status: domain.WfStatusFailed,
			}, nil
		},
	}
	srv := &Server{store: ms}
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "project-1")
	ids := []string{"run-b", "missing", "run-c", "run-a", "run-b2", "run-a"}

	order, runs, err := srv.replayOrder(ctx, ids)

	require.NoError(t, err)
	assert.Equal(t, []int{1, 0, 4, 2, 3, 5}, order)
	require.Len(t, runs, len(ids))
	assert.Nil(t, runs[1], "a missing run keeps its slot nil")
	assert.Equal(t, "run-b", runs[0].ID)
	assert.Equal(t, "run-b2", runs[4].ID)
	assert.Equal(t, "run-c", runs[2].ID)
	assert.Equal(t, "run-a", runs[3].ID)
}
