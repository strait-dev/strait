package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// versionedStore is an API store whose job has a superseded version 1 beside
// its current version 2.
type versionedStore struct{ *APIStoreMock }

func (versionedStore) GetJobAtVersion(_ context.Context, jobID string, version int) (*domain.Job, error) {
	if version != 1 {
		return nil, store.ErrJobVersionNotFound
	}
	return &domain.Job{
		ID: jobID, ProjectID: "proj-1", Version: 1, VersionID: "version-1",
		// The old version was enabled and used workers.
		Enabled: true, ExecutionMode: domain.ExecutionModeWorker, Queue: "old", TimeoutSecs: 30,
	}, nil
}

//nolint:gocritic // The server keeps its own copy of the job.
func newVersionedTestServer(t *testing.T, current domain.Job, enqueued func(*domain.JobRun)) *Server {
	t.Helper()
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			job := current
			job.ID = id
			return &job, nil
		},
		CreateRunFunc: func(context.Context, *domain.JobRun) error { return nil },
		AreJobDependenciesSatisfiedFunc: func(context.Context, *domain.JobRun) (bool, error) {
			return true, nil
		},
	}
	return newTestServer(t, versionedStore{APIStoreMock: ms}, &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		enqueued(run)
		return nil
	}}, nil)
}

func TestTriggerNamingAJobVersion(t *testing.T) {
	t.Parallel()
	current := domain.Job{
		ProjectID: "proj-1", Enabled: true, Version: 2, VersionID: "version-2",
		ExecutionMode: domain.ExecutionModeHTTP, Queue: "new", TimeoutSecs: 30,
	}

	trigger := func(t *testing.T, job domain.Job, body string) (*httptest.ResponseRecorder, *domain.JobRun) {
		t.Helper()
		var enqueued *domain.JobRun
		srv := newVersionedTestServer(t, job, func(run *domain.JobRun) { enqueued = run })
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/jobs/job-1/trigger", body, "proj-1"))
		return w, enqueued
	}

	t.Run("RUNS-013 the run is pinned to the named version", func(t *testing.T) {
		t.Parallel()
		w, run := trigger(t, current, `{"version":1}`)
		require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
		require.NotNil(t, run)
		assert.Equal(t, 1, run.JobVersion)
		assert.Equal(t, "version-1", run.JobVersionID)
		assert.Equal(t, domain.ExecutionModeWorker, run.ExecutionMode)
		assert.Equal(t, "old", run.QueueName)
	})

	t.Run("REST-087 a version the job never had is 404 not_found and makes no run", func(t *testing.T) {
		t.Parallel()
		w, run := trigger(t, current, `{"version":7}`)
		require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"not_found"`)
		assert.Nil(t, run)
	})

	t.Run("RUNS-013 an old version does not start a job disabled since", func(t *testing.T) {
		t.Parallel()
		disabled := current
		disabled.Enabled = false
		w, run := trigger(t, disabled, `{"version":1}`)
		assert.GreaterOrEqual(t, w.Code, http.StatusBadRequest)
		assert.Nil(t, run)
	})

	t.Run("a debounced job takes no version", func(t *testing.T) {
		t.Parallel()
		debounced := current
		debounced.DebounceWindowSecs = 10
		w, run := trigger(t, debounced, `{"version":1}`)
		assert.Equal(t, http.StatusBadRequest, w.Code)
		assert.Nil(t, run)
	})
}

func TestJobVersionPolicyIsPinOnly(t *testing.T) {
	t.Parallel()

	for _, policy := range []string{"latest", "minor"} {
		t.Run("RUNS-217 creating a job with version_policy "+policy+" is refused", func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
			w := httptest.NewRecorder()
			body := `{"project_id":"proj-1","name":"Job","slug":"job","endpoint_url":"https://example.com","version_policy":"` + policy + `"}`

			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/jobs", body, "proj-1"))

			assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, w.Code, w.Body.String())
		})
	}
}
