package api

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestWorkflowReplayRunID(t *testing.T) {
	t.Parallel()
	id := uuid.Must(uuid.NewV7())
	public, err := domain.EncodeID(domain.IDPrefixRun, id)
	require.NoError(t, err)
	for _, raw := range []string{id.String(), public} {
		got, err := workflowRunID(raw)
		require.NoError(t, err, raw)
		assert.Equal(t, id, got)
	}
	for _, raw := range []string{"", "nope", "job_" + public[4:], id.String() + "0"} {
		_, err := workflowRunID(raw)
		require.Error(t, err, raw)
	}
}

func TestWorkflowReplayErrors(t *testing.T) {
	t.Parallel()
	status := func(err error) int {
		var se huma.StatusError
		require.ErrorAs(t, workflowReplayError(err), &se)
		return se.GetStatus()
	}
	assert.Equal(t, http.StatusNotFound, status(store.ErrRunNotFound), "a run of another tenant is not found")
	assert.Equal(t, http.StatusConflict, status(store.ErrRunConflict))
	assert.Equal(t, http.StatusConflict, status(store.ErrWorkflowNotReplayable))
	assert.Equal(t, http.StatusInternalServerError, status(errors.New("boom")))
}

func TestWorkflowReplayWithoutReplayer(t *testing.T) {
	t.Parallel()
	s := &Server{}
	_, err := s.handleReplayWorkflowRun(context.Background(), &WorkflowReplayInput{RunID: uuid.NewString()})
	var se huma.StatusError
	require.ErrorAs(t, err, &se)
	assert.Equal(t, http.StatusServiceUnavailable, se.GetStatus())
}
