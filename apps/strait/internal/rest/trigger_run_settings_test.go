package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// newRunSettingsTestServer serves triggers of one enabled job and reports every run it enqueues.
//
//nolint:gocritic // The server keeps its own copy of the job.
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
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/jobs/job-1/trigger", body, "proj-1"))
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
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/jobs/job-1/trigger", body, "proj-1"))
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

func TestTriggerAttemptTimeout(t *testing.T) {
	t.Parallel()
	job := domain.Job{ProjectID: "proj-1", Enabled: true, MaxAttempts: 3, TimeoutSecs: 30, RunTimeoutSecs: 100000}

	post := func(t *testing.T, path, body string) (*httptest.ResponseRecorder, *domain.JobRun) {
		t.Helper()
		var enqueued *domain.JobRun
		srv := newRunSettingsTestServer(t, job, func(run *domain.JobRun) { enqueued = run })
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, path, body, "proj-1"))
		return w, enqueued
	}

	for name, tc := range map[string]struct {
		body string
		want int
	}{
		"zero keeps the job's":                 {body: `{"timeout_secs":0}`},
		"one second":                           {body: `{"timeout_secs":1}`, want: 1},
		"as long as the job's timeout":         {body: `{"timeout_secs":30}`, want: 30},
		"as long as the run's own run timeout": {body: `{"timeout_secs":20,"run_timeout_secs":20}`, want: 20},
	} {
		t.Run("RUNS-131 "+name, func(t *testing.T) {
			t.Parallel()
			w, run := post(t, "/v2/jobs/job-1/trigger", tc.body)
			require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
			require.NotNil(t, run)
			assert.Equal(t, tc.want, run.TimeoutSecsOverride)
		})
	}

	for name, body := range map[string]string{
		"one second above the job's timeout": `{"timeout_secs":31}`,
		"above the largest a job can set":    `{"timeout_secs":86401}`,
		"negative":                           `{"timeout_secs":-1}`,
		"longer than the run's run timeout":  `{"timeout_secs":21,"run_timeout_secs":20}`,
	} {
		t.Run("RUNS-131 "+name+" is refused and no run is made", func(t *testing.T) {
			t.Parallel()
			w, run := post(t, "/v2/jobs/job-1/trigger", body)
			assert.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
			assert.Nil(t, run)
		})
	}

	t.Run("RUNS-131 a dry run reports the timeout the run would have", func(t *testing.T) {
		t.Parallel()
		w, run := post(t, "/v2/jobs/job-1/trigger", `{"timeout_secs":15,"dry_run":true}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		assert.Nil(t, run)
		assert.Contains(t, w.Body.String(), `"timeout_secs":15`)
	})

	t.Run("RUNS-131 a dry run refuses a timeout above the job's", func(t *testing.T) {
		t.Parallel()
		w, run := post(t, "/v2/jobs/job-1/trigger", `{"timeout_secs":31,"dry_run":true}`)
		assert.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), "the job's timeout of 30 seconds")
		assert.Nil(t, run)
	})
}

func TestBulkTriggerAttemptTimeout(t *testing.T) {
	t.Parallel()
	job := &domain.Job{ID: "job-1", ProjectID: "proj-1", TimeoutSecs: 30, RunTimeoutSecs: 20}
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	for name, item := range map[string]BulkTriggerItem{
		"above the job's timeout":           {TimeoutSecs: 31, RunTimeoutSecs: 100000},
		"above the largest a job can set":   {TimeoutSecs: 86401, RunTimeoutSecs: 100000},
		"negative":                          {TimeoutSecs: -1},
		"longer than the job's run timeout": {TimeoutSecs: 21},
	} {
		t.Run("RUNS-131 an item "+name+" is refused", func(t *testing.T) {
			t.Parallel()
			var status huma.StatusError
			_, err := srv.readBulkTriggerItem(job, &item, 0)
			require.ErrorAs(t, err, &status)
			assert.Equal(t, http.StatusBadRequest, status.GetStatus())
		})
	}

	t.Run("RUNS-131 an item's timeout is stored on its run", func(t *testing.T) {
		t.Parallel()
		item := BulkTriggerItem{TimeoutSecs: 15}
		read, err := srv.readBulkTriggerItem(job, &item, 0)
		require.NoError(t, err)
		base := newTriggerRunBase(context.Background(), &TriggerJobInput{}, bulkTriggerJobRoute, time.Now())
		run, err := srv.newTriggerRun(base, &triggerRequestState{job: job, req: read.req})
		require.NoError(t, err)
		assert.Equal(t, 15, run.TimeoutSecsOverride)
	})
}
