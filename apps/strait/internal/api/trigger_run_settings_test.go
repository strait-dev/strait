package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newRunSettingsTestServer serves triggers of one enabled job and reports every run it enqueues.
func newRunSettingsTestServer(t *testing.T, job domain.Job, enqueued func(*domain.JobRun)) *Server {
	t.Helper()
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			stored := job
			stored.ID = id
			return &stored, nil
		},
		CreateRunFunc: func(context.Context, *domain.JobRun) error { return nil },
		AreJobDependenciesSatisfiedFunc: func(context.Context, *domain.JobRun) (bool, error) {
			return true, nil
		},
	}
	return newTestServer(t, ms, &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		if enqueued != nil {
			enqueued(run)
		}
		return nil
	}}, nil)
}

func TestTriggerRunMaxAttempts(t *testing.T) {
	t.Parallel()
	job := domain.Job{ProjectID: "proj-1", Enabled: true, MaxAttempts: 3, TimeoutSecs: 30}

	trigger := func(t *testing.T, body string) (int, *domain.JobRun) {
		t.Helper()
		var enqueued *domain.JobRun
		srv := newRunSettingsTestServer(t, job, func(run *domain.JobRun) { enqueued = run })
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/jobs/job-1/trigger", body, "proj-1"))
		return w.Code, enqueued
	}

	t.Run("RUNS-100 max_attempts on the trigger is stored on the run", func(t *testing.T) {
		t.Parallel()
		code, run := trigger(t, `{"max_attempts":5}`)
		require.Equal(t, http.StatusCreated, code)
		require.NotNil(t, run)
		assert.Equal(t, 5, run.MaxAttemptsOverride)
	})

	t.Run("RUNS-100 max_attempts above the cap is refused and no run is made", func(t *testing.T) {
		t.Parallel()
		code, run := trigger(t, `{"max_attempts":101}`)
		assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, code)
		assert.Nil(t, run)
	})
}

func TestTriggerRunTimeout(t *testing.T) {
	t.Parallel()
	job := domain.Job{ProjectID: "proj-1", Enabled: true, MaxAttempts: 3, TimeoutSecs: 30, RunTimeoutSecs: 600}

	trigger := func(t *testing.T, body string) (int, *domain.JobRun) {
		t.Helper()
		var enqueued *domain.JobRun
		srv := newRunSettingsTestServer(t, job, func(run *domain.JobRun) { enqueued = run })
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/jobs/job-1/trigger", body, "proj-1"))
		return w.Code, enqueued
	}

	for name, tc := range map[string]struct {
		body string
		want int
	}{
		"zero keeps the job's": {body: `{"run_timeout_secs":0}`, want: 0},
		"one second":           {body: `{"run_timeout_secs":1}`, want: 1},
		"the largest allowed":  {body: `{"run_timeout_secs":2592000}`, want: 2592000},
	} {
		t.Run("RUNS-132 "+name, func(t *testing.T) {
			t.Parallel()
			code, run := trigger(t, tc.body)
			require.Equal(t, http.StatusCreated, code)
			require.NotNil(t, run)
			assert.Equal(t, tc.want, run.RunTimeoutSecsOverride)
		})
	}

	for name, body := range map[string]string{
		"above the largest": `{"run_timeout_secs":2592001}`,
		"negative":          `{"run_timeout_secs":-1}`,
	} {
		t.Run("RUNS-132 "+name+" is refused and no run is made", func(t *testing.T) {
			t.Parallel()
			code, run := trigger(t, body)
			assert.Contains(t, []int{http.StatusBadRequest, http.StatusUnprocessableEntity}, code)
			assert.Nil(t, run)
		})
	}
}
