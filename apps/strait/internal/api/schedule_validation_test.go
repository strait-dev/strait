package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTRIG041_UnknownOverlapPolicyRefusedAtCreateAndUpdate(t *testing.T) {
	t.Parallel()

	const job = `{"project_id":"proj-1","name":"Job","slug":"job","endpoint_url":"https://example.com","cron":"* * * * *","cron_overlap_policy":"queue"}`

	newStore := func(writes *int) *APIStoreMock {
		return &APIStoreMock{
			CreateJobFunc: func(context.Context, *domain.Job) error {
				*writes++
				return nil
			},
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: "proj-1", Name: "Job", Slug: "job", Enabled: true, TimeoutSecs: 60}, nil
			},
			UpdateJobFunc: func(context.Context, store.TenantScope, *domain.Job) error {
				*writes++
				return nil
			},
		}
	}

	cases := []struct {
		name, method, path, body string
		status                   int
		refusal                  string
	}{
		{"TRIG-041 create refuses an unknown policy", http.MethodPost, "/v1/jobs", job, http.StatusUnprocessableEntity, "cron_overlap_policy"},
		{"TRIG-041 batch create refuses an unknown policy", http.MethodPost, "/v1/jobs/batch", `{"jobs":[` + job + `]}`, http.StatusBadRequest, "validation failed"},
		{"TRIG-041 update refuses an unknown policy", http.MethodPatch, "/v1/jobs/job-1", `{"cron_overlap_policy":"queue"}`, http.StatusUnprocessableEntity, "cron_overlap_policy"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			writes := 0
			srv := newTestServer(t, newStore(&writes), &mockQueue{}, nil)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(tc.method, tc.path, tc.body))

			assert.Equal(t, tc.status, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), tc.refusal)
			assert.Zero(t, writes)
		})
	}
}

func TestTRIG004_APIRefusesSchedulesUnderTheMinimumInterval(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-004 a workflow cannot fire every second", func(t *testing.T) {
		t.Parallel()
		for _, expr := range []string{"@every 1s", "@every 45s", "CRON_TZ=UTC @every 1s"} {
			require.ErrorIs(t, validateWorkflowConfig(expr, "", 0), domain.ErrScheduleTooFrequent, expr)
		}
		require.NoError(t, validateWorkflowConfig("@every 1m", "", 0))
	})

	t.Run("TRIG-004 a job schedule takes five fields only", func(t *testing.T) {
		t.Parallel()
		for _, expr := range []string{"@every 1s", "* * * * * *"} {
			require.Error(t, validateCreateJobCronFields(&CreateJobRequest{Cron: expr}), expr)
		}
		require.NoError(t, validateCreateJobCronFields(&CreateJobRequest{Cron: "* * * * *"}))
	})
}

func TestTRIG050_APIExecutionWindowFollowsLocalTimeAcrossDST(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-050 a window inside the skipped hour waits for the next day", func(t *testing.T) {
		t.Parallel()
		now := time.Date(2026, time.March, 8, 5, 0, 0, 0, time.UTC) // 00:00 EST
		got, err := alignToExecutionWindow(nil, now, "* 2 * * *", "America/New_York")
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, time.Date(2026, time.March, 9, 6, 0, 0, 0, time.UTC), *got)
	})
}
