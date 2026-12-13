package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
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

// A project may raise its minimum interval above the 60 s default. Every route
// that saves a schedule holds to it, a copy of an older, faster one included.
func TestTRIG004_ProjectMinimumIntervalHoldsOnEveryRouteThatSavesASchedule(t *testing.T) {
	t.Parallel()

	const (
		tooOften = "* * * * *"
		allowed  = "*/5 * * * *"
	)
	newStore := func(sourceCron string, writes *int) *APIStoreMock {
		job := func(id string) *domain.Job {
			return &domain.Job{ID: id, ProjectID: "proj-1", Name: "Job", Slug: "job", Enabled: true, TimeoutSecs: 60, Cron: sourceCron, EndpointURL: "https://example.com"}
		}
		workflow := func(id string) *domain.Workflow {
			return &domain.Workflow{ID: id, ProjectID: "proj-1", Name: "Flow", Slug: "flow", Cron: sourceCron}
		}
		write := func() { *writes++ }
		return &APIStoreMock{
			GetProjectQuotaFunc: func(context.Context, store.ProjectScope) (*store.ProjectQuota, error) {
				return &store.ProjectQuota{MinScheduleIntervalSecs: 300}, nil
			},
			GetJobFunc:             func(_ context.Context, id string) (*domain.Job, error) { return job(id), nil },
			CreateJobFunc:          func(context.Context, *domain.Job) error { write(); return nil },
			UpdateJobFunc:          func(context.Context, store.TenantScope, *domain.Job) error { write(); return nil },
			GetWorkflowFunc:        func(_ context.Context, id string) (*domain.Workflow, error) { return workflow(id), nil },
			CreateWorkflowStepFunc: func(context.Context, *domain.WorkflowStep) error { return nil },
			CreateWorkflowFunc:     func(context.Context, *domain.Workflow) error { write(); return nil },
			UpdateWorkflowFunc:     func(context.Context, *domain.Workflow) error { write(); return nil },
			ListStepsByWorkflowFunc: func(context.Context, string) ([]domain.WorkflowStep, error) {
				return nil, nil
			},
		}
	}
	job := func(cron string) string {
		return `{"project_id":"proj-1","name":"Job","slug":"job","endpoint_url":"https://example.com","cron":"` + cron + `"}`
	}
	workflow := func(cron string) string {
		return `{"project_id":"proj-1","name":"Flow","slug":"flow","cron":"` + cron + `","steps":[{"step_ref":"a","job_id":"job-1"}]}`
	}
	patch := func(cron string) string { return `{"cron":"` + cron + `"}` }
	clone := func(string) string { return `{"name":"Copy","slug":"copy"}` }

	routes := []struct {
		name, method, path string
		body               func(cron string) string
		refused            int
	}{
		{"create job", http.MethodPost, "/v1/jobs", job, http.StatusBadRequest},
		{"batch create jobs", http.MethodPost, "/v1/jobs/batch", func(cron string) string { return `{"jobs":[` + job(cron) + `]}` }, http.StatusBadRequest},
		{"update job", http.MethodPatch, "/v1/jobs/job-1", patch, http.StatusBadRequest},
		{"clone job", http.MethodPost, "/v1/jobs/job-1/clone", clone, http.StatusBadRequest},
		{"create workflow", http.MethodPost, "/v1/workflows", workflow, http.StatusBadRequest},
		{"update workflow", http.MethodPatch, "/v1/workflows/wf-1", patch, http.StatusBadRequest},
		{"clone workflow", http.MethodPost, "/v1/workflows/wf-1/clone", clone, http.StatusBadRequest},
	}
	for _, route := range routes {
		serve := func(t *testing.T, cron string) (*httptest.ResponseRecorder, int) {
			t.Helper()
			writes := 0
			// A clone copies the stored schedule; every other route replaces an hourly one.
			stored := "0 * * * *"
			if strings.HasPrefix(route.name, "clone") {
				stored = cron
			}
			srv := newTestServer(t, newStore(stored, &writes), &mockQueue{}, nil)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(route.method, route.path, route.body(cron)))
			return w, writes
		}
		t.Run("TRIG-004 "+route.name+" refuses a schedule under the project minimum", func(t *testing.T) {
			t.Parallel()
			w, writes := serve(t, tooOften)
			assert.Equal(t, route.refused, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "minimum")
			assert.Zero(t, writes)
		})
		t.Run("TRIG-004 "+route.name+" takes a schedule at the project minimum", func(t *testing.T) {
			t.Parallel()
			w, writes := serve(t, allowed)
			assert.Less(t, w.Code, http.StatusMultipleChoices, w.Body.String())
			assert.Positive(t, writes)
		})
	}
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
