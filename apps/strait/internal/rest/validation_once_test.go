package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A handler no longer validates its own body, so the bridge must refuse a body
// that breaks a tag before the handler touches the store.
func TestREST385_AnInvalidBodyIsRefusedBeforeTheHandler(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/job-groups", `{}`, "proj-1"))

	assert.Equal(t, http.StatusUnprocessableEntity, w.Code, w.Body.String())
	assert.Empty(t, ms.CreateJobGroupCalls())
}

// The batch body has no dive tag, so the bridge does not reach its jobs. Each
// job's tags are still checked, and only the broken one is refused.
func TestREST386_EveryJobOfABatchIsValidated(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		CreateJobFunc: func(_ context.Context, job *domain.Job) error {
			job.ID = "job-" + job.Slug
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"jobs":[
		{"project_id":"proj-1","name":"Job A","slug":"job-a","endpoint_url":"https://example.com/a"},
		{"project_id":"proj-1","name":"Job B","slug":"job-b","endpoint_url":"https://example.com/b","endpoint_signing_secret":"short"}
	]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs/bulk-create", body))

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var resp BatchCreateJobsResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Len(t, resp.Results, 2)
	assert.NotNil(t, resp.Results[0].Job)
	assert.Nil(t, resp.Results[0].Error)
	assert.Nil(t, resp.Results[1].Job)
	require.NotNil(t, resp.Results[1].Error)
}
