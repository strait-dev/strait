package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestHandleCompensatePipelineRun covers what the undo route answers. The undo itself is proved in
// internal/pipelines.
func TestHandleCompensatePipelineRun(t *testing.T) {
	t.Parallel()
	post := func(t *testing.T, status domain.PipelineRunStatus, undo domain.UndoState, callback PipelineCallback) *httptest.ResponseRecorder {
		t.Helper()
		// The run is read twice before its undo starts, and again for the answer.
		var reads atomic.Int32
		ms := &APIStoreMock{GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			undo := undo
			if reads.Add(1) > 2 {
				undo = domain.UndoRunning
			}
			return &domain.PipelineRun{ID: id, ProjectID: "proj-1", PipelineID: "wf-1", Status: status, UndoState: undo}, nil
		}}
		srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, nil, callback, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/runs/wr-1/undo", "", "proj-1"))
		return w
	}
	refuse := func(err error) *mockPipelineTrigger {
		return &mockPipelineTrigger{undoPipelineRunFn: func(context.Context, string) (*domain.PipelineRun, error) { return nil, err }}
	}

	t.Run("PIPE-158 the answer is the run with its undo under way", func(t *testing.T) {
		t.Parallel()
		w := post(t, domain.WfStatusFailed, domain.UndoNone, &mockPipelineTrigger{})
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var run Run
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &run))
		assert.Equal(t, "wr-1", run.ID)
		assert.Equal(t, domain.RunStateFailed, run.Status)
		require.NotNil(t, run.Pipeline)
		assert.Equal(t, domain.UndoRunning, *run.Pipeline.UndoStatus)
	})

	for name, tc := range map[string]struct {
		status   domain.PipelineRunStatus
		undo     domain.UndoState
		callback PipelineCallback
		want     int
	}{
		"a running run":             {domain.WfStatusRunning, domain.UndoNone, &mockPipelineTrigger{}, http.StatusConflict},
		"a completed run":           {domain.WfStatusCompleted, domain.UndoNone, &mockPipelineTrigger{}, http.StatusConflict},
		"an undo under way":         {domain.WfStatusFailed, domain.UndoRunning, &mockPipelineTrigger{}, http.StatusConflict},
		"an undo that ended":        {domain.WfStatusFailed, domain.UndoDone, &mockPipelineTrigger{}, http.StatusConflict},
		"nothing to undo":           {domain.WfStatusFailed, domain.UndoNone, refuse(fmt.Errorf("%w: no step", domain.ErrUndoRefused)), http.StatusConflict},
		"the store fails":           {domain.WfStatusFailed, domain.UndoNone, refuse(errors.New("db write failed")), http.StatusInternalServerError},
		"no pipeline engine at all": {domain.WfStatusFailed, domain.UndoNone, nil, http.StatusServiceUnavailable},
	} {
		t.Run("PIPE-158 "+name, func(t *testing.T) {
			t.Parallel()
			w := post(t, tc.status, tc.undo, tc.callback)
			require.Equal(t, tc.want, w.Code, w.Body.String())
			assert.NotContains(t, w.Body.String(), "db write failed")
		})
	}
}
