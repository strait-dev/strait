package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

func TestValidateWindowsAgainstRetention_TRIG051(t *testing.T) {
	t.Parallel()

	srv := &Server{
		config: &config.Config{
			RunRetentionShort: 720 * time.Hour, // 30 days = 2592000 seconds
		},
	}
	maxSecs := int(srv.config.RunRetentionShort.Seconds())

	tests := []struct {
		name    string
		rlw     int
		dw      int
		wantErr bool
	}{
		{"both zero", 0, 0, false},
		{"rate_limit within retention", 3600, 0, false},
		{"dedup within retention", 0, 3600, false},
		{"rate_limit at max", maxSecs, 0, false},
		{"dedup at max", 0, maxSecs, false},
		{"rate_limit exceeds retention", maxSecs + 1, 0, true},
		{"dedup exceeds retention", 0, maxSecs + 1, true},
		{"both exceed retention", maxSecs + 1, maxSecs + 1, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := srv.validateWindowsAgainstRetention(tt.rlw, tt.dw)
			assert.Equal(
				t, tt.wantErr,

				(err != nil))
		})
	}
}

func TestValidateWindowsAgainstRetention_NilConfig(t *testing.T) {
	t.Parallel()

	srv := &Server{config: nil}
	assert.NoError(t, srv.
		validateWindowsAgainstRetention(999999999, 999999999))
}

func TestHandleJobTriggerWindowCap(t *testing.T) {
	t.Parallel()

	store := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-1", Name: "job", Slug: "job", EndpointURL: "https://example.com", Enabled: true}, nil
		},
		UpdateJobFunc: func(context.Context, store.TenantScope, *domain.Job) error { return nil },
	}
	srv := newTestServer(t, store, &mockQueue{}, nil)
	serve := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(method, path, body))
		return w
	}

	for _, field := range []string{"debounce_window_secs", "batch_window_secs"} {
		created := serve(http.MethodPost, "/v1/jobs/", `{"project_id":"project-1","name":"job","slug":"job",`+
			`"endpoint_url":"https://example.com","`+field+`":86401}`)
		require.Equal(t, http.StatusBadRequest, created.Code, created.Body.String())
		assert.Contains(t, created.Body.String(), field+" must not exceed 86400")

		changed := serve(http.MethodPatch, "/v1/jobs/job-1", `{"`+field+`":86401}`)
		require.Equal(t, http.StatusBadRequest, changed.Code, changed.Body.String())
		assert.Contains(t, changed.Body.String(), field+" must not exceed 86400")
		assert.Empty(t, store.UpdateJobCalls(), "a refused change reached the store")
	}

	atCap := serve(http.MethodPatch, "/v1/jobs/job-1", `{"debounce_window_secs":86400}`)
	assert.Equal(t, http.StatusOK, atCap.Code, atCap.Body.String())
}

// A PATCH saves every trigger window field it accepts, and the debounce and
// batch exclusion is checked on the job that would be saved.
func TestUpdateJobTriggerWindows(t *testing.T) {
	t.Parallel()

	patch := func(t *testing.T, current domain.Job, body string) (*httptest.ResponseRecorder, *domain.Job) {
		t.Helper()
		current.ID, current.ProjectID, current.Name, current.Slug = "job-1", "proj-1", "job", "job"
		current.EndpointURL, current.Enabled = "https://example.com", true
		var saved *domain.Job
		ms := &APIStoreMock{
			GetJobFunc: func(context.Context, string) (*domain.Job, error) {
				job := current
				return &job, nil
			},
			UpdateJobFunc: func(_ context.Context, _ store.TenantScope, job *domain.Job) error {
				saved = job
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPatch, "/v1/jobs/job-1", body))
		return w, saved
	}

	t.Run("REST-352 debounce and batch fields are saved", func(t *testing.T) {
		t.Parallel()

		w, saved := patch(t, domain.Job{}, `{"debounce_window_secs":30}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.NotNil(t, saved)
		assert.Equal(t, 30, saved.DebounceWindowSecs)

		w, saved = patch(t, domain.Job{}, `{"batch_window_secs":60,"batch_max_size":25}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.NotNil(t, saved)
		assert.Equal(t, 60, saved.BatchWindowSecs)
		assert.Equal(t, 25, saved.BatchMaxSize)

		w, saved = patch(t, domain.Job{BatchWindowSecs: 60, BatchMaxSize: 25}, `{"batch_window_secs":0,"batch_max_size":0}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.NotNil(t, saved)
		assert.Zero(t, saved.BatchWindowSecs)
		assert.Zero(t, saved.BatchMaxSize)

		w, saved = patch(t, domain.Job{DebounceWindowSecs: 30}, `{"description":"unrelated"}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.NotNil(t, saved)
		assert.Equal(t, 30, saved.DebounceWindowSecs)
	})

	t.Run("REST-353 debounce and batch are exclusive on the merged job", func(t *testing.T) {
		t.Parallel()

		for _, tt := range []struct {
			current domain.Job
			body    string
		}{
			{current: domain.Job{DebounceWindowSecs: 30}, body: `{"batch_window_secs":60}`},
			{current: domain.Job{BatchWindowSecs: 60}, body: `{"debounce_window_secs":30}`},
			{body: `{"debounce_window_secs":30,"batch_window_secs":60}`},
		} {
			w, saved := patch(t, tt.current, tt.body)
			assert.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "mutually exclusive")
			assert.Nil(t, saved, "a refused change reached the store")
		}

		w, saved := patch(t, domain.Job{DebounceWindowSecs: 30}, `{"debounce_window_secs":0,"batch_window_secs":60}`)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.NotNil(t, saved)
		assert.Zero(t, saved.DebounceWindowSecs)
		assert.Equal(t, 60, saved.BatchWindowSecs)
	})
}
