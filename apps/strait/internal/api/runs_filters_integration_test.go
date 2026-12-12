//go:build integration

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

var (
	runsFilterTestDB     *testutil.TestDB
	runsFilterTestDBOnce sync.Once
)

func getRunsFilterTestDB(t *testing.T) *testutil.TestDB {
	t.Helper()

	runsFilterTestDBOnce.Do(func() {
		ctx := context.Background()
		var err error
		runsFilterTestDB, err = testutil.SetupSharedTestDB(ctx, "../../migrations", "api-runs-filter")
		require.NoError(
			t,
			err)
	})
	require.False(t,

		runsFilterTestDB ==
			nil || runsFilterTestDB.
			Pool ==
			nil)

	return runsFilterTestDB
}

func runsFilterStoreForTest(t *testing.T) *store.Queries {
	t.Helper()
	return store.New(getRunsFilterTestDB(t).Pool)
}

func cleanRunsFilterTables(t *testing.T, ctx context.Context) {
	t.Helper()
	require.NoError(
		t,
		getRunsFilterTestDB(t).CleanTables(
			ctx))
}

func createRunsFilterJob(t *testing.T, ctx context.Context, st *store.Queries, projectID string, mode domain.ExecutionMode) *domain.Job {
	t.Helper()

	job := &domain.Job{
		ID:            uuid.Must(uuid.NewV7()).String(),
		ProjectID:     projectID,
		Name:          "job-" + uuid.Must(uuid.NewV7()).String(),
		Slug:          "slug-" + uuid.Must(uuid.NewV7()).String(),
		EndpointURL:   "https://example.com/integration-test",
		MaxAttempts:   3,
		TimeoutSecs:   300,
		Enabled:       true,
		ExecutionMode: mode,
		Queue:         "default",
	}
	require.NoError(
		t,
		st.CreateJob(ctx,
			job))

	return job
}

func createRunsFilterRun(t *testing.T, ctx context.Context, st *store.Queries, job *domain.Job, status domain.RunStateName, tags map[string]string, triggeredBy string, reason domain.FailureReason, executionMode domain.ExecutionMode) *domain.JobRun {
	t.Helper()

	now := time.Now().UTC()
	run := &domain.JobRun{
		ID:            uuid.Must(uuid.NewV7()).String(),
		JobID:         job.ID,
		ProjectID:     job.ProjectID,
		Status:        status,
		Attempt:       1,
		Payload:       json.RawMessage(`{"integration":true}`),
		TriggeredBy:   triggeredBy,
		StartedAt:     &now,
		HeartbeatAt:   &now,
		ExecutionMode: executionMode,
		Tags:          tags,
	}

	if status != domain.RunStateRunning {
		run.Status = domain.RunStateRunning
	}
	require.NoError(
		t,
		st.CreateRun(ctx,
			run))

	if status != domain.RunStateRunning {
		fields := map[string]any{
			"finished_at": now,
		}
		if status != domain.RunStateCompleted {
			fields["error"] = "integration failure"
		}
		if status == domain.RunStateFailed || status == domain.RunStateDeadLetter {
			fields["failure_reason"] = reason
		}
		require.NoError(
			t,
			st.UpdateRunStatus(ctx, run.ID, domain.
				RunStateRunning,
				status, fields,
			))
	}

	return run
}

func decodeRunListResponse(t *testing.T, body []byte) []domain.JobRun {
	t.Helper()

	var resp struct {
		Data []domain.JobRun `json:"data"`
	}
	require.NoError(
		t,
		json.Unmarshal(body,
			&resp))

	return resp.Data
}

func TestHandleListRuns_TagFilterComposesWithOtherFilters(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st := runsFilterStoreForTest(t)
	cleanRunsFilterTables(t, ctx)

	projectID := testutil.ID("proj-runs-filters-compose")
	job := createRunsFilterJob(t, ctx, st, projectID, domain.ExecutionModeWorker)

	matching := createRunsFilterRun(t, ctx, st, job, domain.RunStateFailed, map[string]string{"team": "infra"}, "api", domain.FailureReasonJobError, domain.ExecutionModeWorker)
	createRunsFilterRun(t, ctx, st, job, domain.RunStateFailed, map[string]string{"team": "infra"}, "cron", domain.FailureReasonJobError, domain.ExecutionModeWorker)
	createRunsFilterRun(t, ctx, st, job, domain.RunStateFailed, map[string]string{"team": "infra"}, "api", domain.FailureReasonUnreachable, domain.ExecutionModeWorker)
	createRunsFilterRun(t, ctx, st, job, domain.RunStateFailed, map[string]string{"team": "app"}, "api", domain.FailureReasonJobError, domain.ExecutionModeWorker)
	createRunsFilterRun(t, ctx, st, job, domain.RunStateCompleted, map[string]string{"team": "infra"}, "api", domain.FailureReasonNone, domain.ExecutionModeWorker)

	srv := newTestServer(t, st, nil, nil)
	req := authedProjectRequest(http.MethodGet, "/v1/runs?tag_key=team&tag_value=infra&status=failed&triggered_by=api&failure_reason=job_error&limit=10", "", projectID)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t,

		http.StatusOK,
		w.Code,
	)

	runs := decodeRunListResponse(t, w.Body.Bytes())
	require.Len(t, runs,

		1)
	require.Equal(t,

		matching.
			ID, runs[0].
			ID)
}

func TestHandleListRuns_StatusesMultiValueFiltersResults(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st := runsFilterStoreForTest(t)
	cleanRunsFilterTables(t, ctx)

	projectID := testutil.ID("proj-runs-statuses")
	workerJob := createRunsFilterJob(t, ctx, st, projectID, domain.ExecutionModeWorker)
	httpJob := createRunsFilterJob(t, ctx, st, projectID, domain.ExecutionModeHTTP)

	failedRun := createRunsFilterRun(t, ctx, st, workerJob, domain.RunStateFailed, map[string]string{"team": "infra"}, "api", domain.FailureReasonJobError, domain.ExecutionModeWorker)
	timedOutRun := createRunsFilterRun(t, ctx, st, workerJob, domain.RunStateTimedOut, map[string]string{"team": "infra"}, "api", domain.FailureReasonJobError, domain.ExecutionModeWorker)
	createRunsFilterRun(t, ctx, st, workerJob, domain.RunStateCompleted, map[string]string{"team": "infra"}, "api", domain.FailureReasonNone, domain.ExecutionModeWorker)
	createRunsFilterRun(t, ctx, st, workerJob, domain.RunStateFailed, map[string]string{"team": "app"}, "api", domain.FailureReasonJobError, domain.ExecutionModeWorker)
	createRunsFilterRun(t, ctx, st, httpJob, domain.RunStateFailed, map[string]string{"team": "infra"}, "api", domain.FailureReasonJobError, domain.ExecutionModeHTTP)

	srv := newTestServer(t, st, nil, nil)
	req := authedProjectRequest(http.MethodGet, "/v1/runs?tag_key=team&tag_value=infra&statuses[]=failed&statuses[]=timed_out&execution_mode=worker&limit=10", "", projectID)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t,

		http.StatusOK,
		w.Code,
	)

	runs := decodeRunListResponse(t, w.Body.Bytes())
	require.Len(t, runs,

		2)

	gotIDs := []string{runs[0].ID, runs[1].ID}
	slices.Sort(gotIDs)
	wantIDs := []string{failedRun.ID, timedOutRun.ID}
	slices.Sort(wantIDs)
	require.True(t,
		slices.
			Equal(gotIDs,
				wantIDs))
}

func TestHandleListRuns_JobIDFilter(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	st := runsFilterStoreForTest(t)
	cleanRunsFilterTables(t, ctx)

	projectID := testutil.ID("proj-runs-job-filter")
	otherProjectID := testutil.ID("proj-runs-job-filter-other")
	job := createRunsFilterJob(t, ctx, st, projectID, domain.ExecutionModeHTTP)
	sibling := createRunsFilterJob(t, ctx, st, projectID, domain.ExecutionModeHTTP)
	foreign := createRunsFilterJob(t, ctx, st, otherProjectID, domain.ExecutionModeHTTP)

	failed := createRunsFilterRun(t, ctx, st, job, domain.RunStateFailed, nil, "api", domain.FailureReasonJobError, domain.ExecutionModeHTTP)
	completed := createRunsFilterRun(t, ctx, st, job, domain.RunStateCompleted, nil, "api", domain.FailureReasonNone, domain.ExecutionModeHTTP)
	// The sibling's runs are newer, so a filter that is ignored lists them first.
	siblingRun := createRunsFilterRun(t, ctx, st, sibling, domain.RunStateCompleted, nil, "api", domain.FailureReasonNone, domain.ExecutionModeHTTP)
	foreignRun := createRunsFilterRun(t, ctx, st, foreign, domain.RunStateCompleted, nil, "api", domain.FailureReasonNone, domain.ExecutionModeHTTP)

	srv := newTestServer(t, st, nil, nil)
	list := func(t *testing.T, query string) (int, []domain.JobRun) {
		t.Helper()
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs?"+query, "", projectID))
		if w.Code != http.StatusOK {
			return w.Code, nil
		}
		return w.Code, decodeRunListResponse(t, w.Body.Bytes())
	}
	ids := func(runs []domain.JobRun) []string {
		out := make([]string, 0, len(runs))
		for _, run := range runs {
			out = append(out, run.ID)
		}
		slices.Sort(out)
		return out
	}

	t.Run("REST-206 job_id lists only that job's runs", func(t *testing.T) {
		code, runs := list(t, "job_id="+job.ID)
		require.Equal(t, http.StatusOK, code)
		want := []string{failed.ID, completed.ID}
		slices.Sort(want)
		require.Equal(t, want, ids(runs))
		for _, run := range runs {
			require.Equal(t, job.ID, run.JobID)
		}
	})

	t.Run("REST-206 job_id composes with the state filter and the page limit", func(t *testing.T) {
		code, runs := list(t, "job_id="+job.ID+"&status=failed")
		require.Equal(t, http.StatusOK, code)
		require.Equal(t, []string{failed.ID}, ids(runs))

		code, runs = list(t, "job_id="+job.ID+"&limit=1")
		require.Equal(t, http.StatusOK, code)
		require.Len(t, runs, 1)
	})

	t.Run("REST-206 job_id of another project lists nothing", func(t *testing.T) {
		code, runs := list(t, "job_id="+foreign.ID)
		require.Equal(t, http.StatusOK, code)
		require.Empty(t, runs)
		require.NotContains(t, ids(runs), foreignRun.ID)
	})

	t.Run("REST-206 no job_id still lists the project's runs", func(t *testing.T) {
		code, runs := list(t, "limit=50")
		require.Equal(t, http.StatusOK, code)
		want := []string{failed.ID, completed.ID, siblingRun.ID}
		slices.Sort(want)
		require.Equal(t, want, ids(runs))
	})

	t.Run("REST-271 job_id takes every spelling a path takes", func(t *testing.T) {
		want := []string{failed.ID, completed.ID}
		slices.Sort(want)
		for name, spelled := range map[string]string{
			"upper case": strings.ToUpper(job.ID),
			"no hyphens": strings.ReplaceAll(job.ID, "-", ""),
			"braced":     "{" + job.ID + "}",
			"urn":        "urn:uuid:" + job.ID,
		} {
			code, runs := list(t, "job_id="+url.QueryEscape(spelled))
			require.Equal(t, http.StatusOK, code, name)
			require.Equal(t, want, ids(runs), name)
		}
	})

	t.Run("REST-206 a job_id that is not an id is a 400", func(t *testing.T) {
		code, _ := list(t, "job_id=not-a-real-schedule")
		require.Equal(t, http.StatusBadRequest, code)
	})
}
