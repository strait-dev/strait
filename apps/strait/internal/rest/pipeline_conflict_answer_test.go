package rest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestPipelineTriggerAnswers pins what a trigger of a pipeline that cannot start answers: a disabled one is a conflict,
// and a database that failed is a server error without its text.
func TestPipelineTriggerAnswers(t *testing.T) {
	t.Parallel()
	enabled := func(on bool) func(context.Context, string) (*domain.Pipeline, error) {
		return func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-1", Enabled: on, Version: 1}, nil
		}
	}
	failed := errors.New("connection reset by peer")

	for _, tc := range []struct {
		name    string
		store   *APIStoreMock
		trigger *mockPipelineTrigger
		status  int
		code    string
	}{
		{"REST-254 a disabled pipeline", &APIStoreMock{GetPipelineFunc: enabled(false)}, &mockPipelineTrigger{}, http.StatusConflict, ErrorCodeConflict},
		{
			"REST-255 a run that cannot be written", &APIStoreMock{GetPipelineFunc: enabled(true)},
			&mockPipelineTrigger{triggerPipelineFn: func(context.Context, string, string, json.RawMessage, string, []domain.StepOverride) (*domain.PipelineRun, error) {
				return nil, failed
			}},
			http.StatusInternalServerError, ErrorCodeInternalError,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv := newPipelineTestServer(t, tc.store, &mockQueue{}, nil, tc.trigger)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/pipelines/pipeline-1/trigger", `{}`, "proj-1"))

			require.Equal(t, tc.status, w.Code, w.Body.String())
			var answer ErrorResponse
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &answer))
			assert.Equal(t, tc.code, answer.Error.Code)
			assert.NotContains(t, w.Body.String(), "connection reset")
		})
	}
}

// TestPipelineCreateWithoutItsPolicy_REST255 fails the read of the limits that a definition is checked against.
func TestPipelineCreateWithoutItsPolicy_REST255(t *testing.T) {
	t.Parallel()
	srv := newPipelineTestServer(t, &APIStoreMock{
		GetPipelinePolicyByProjectFunc: func(context.Context, string) (*domain.PipelinePolicy, error) {
			return nil, errors.New("connection reset by peer")
		},
	}, &mockQueue{}, nil, &mockPipelineTrigger{})
	w := httptest.NewRecorder()

	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/pipelines",
		`{"name":"w","slug":"w","steps":[{"step_ref":"a","step_type":"wait_for_event","event_key":"k"}]}`, "proj-1"))

	require.Equal(t, http.StatusInternalServerError, w.Code, w.Body.String())
	assert.Contains(t, w.Body.String(), ErrorCodeInternalError)
	assert.NotContains(t, w.Body.String(), "connection reset")
}
