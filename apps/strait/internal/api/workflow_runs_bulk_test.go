package api

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestReplayOrderSortsByWorkflowAndKeepsMissingSlots(t *testing.T) {
	t.Parallel()

	workflows := map[string]string{
		"run-a":  "wf-2",
		"run-b":  "wf-1",
		"run-b2": "wf-1",
		"run-c":  "wf-2",
	}
	ms := &APIStoreMock{
		GetWorkflowRunFunc: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
			workflowID, ok := workflows[id]
			if !ok {
				return nil, store.ErrWorkflowRunNotFound
			}
			return &domain.WorkflowRun{
				ID: id, ProjectID: "project-1", WorkflowID: workflowID,
				WorkflowVersion: 1, Status: domain.WfStatusFailed,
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
	assert.Same(t, runs[3], runs[5], "a duplicate id names the same loaded run")
}

func TestBulkReplayRetryErrorKeepsLimitAndDisabledConflicts(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 409, answerOf(replayRetryError(domain.WorkflowRunLimitReached("wf-1", 2))).status)
	assert.Equal(t, 409, answerOf(replayRetryError(domain.ErrWorkflowDisabled)).status)
	assert.Equal(t, 500, answerOf(replayRetryError(assert.AnError)).status)
}
