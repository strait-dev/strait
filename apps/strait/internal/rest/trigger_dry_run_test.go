//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestHandleTriggerDryRunReturnsValidationResult(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{
		GetJobFunc: func(_ context.Context, jobID string) (*domain.Job, error) {
			require.Equal(t, "job-1", jobID)

			return &domain.Job{
				ID:          jobID,
				ProjectID:   "project-1",
				Name:        "Export",
				Slug:        "export",
				Enabled:     true,
				TimeoutSecs: 60,
				MaxAttempts: 2,
			}, nil
		},
		GetProjectQuotaFunc: func(_ context.Context, scope store.ProjectScope) (*store.ProjectQuota, error) {
			projectID := scope.ProjectID()
			require.Equal(t, "project-1",
				projectID)

			return &store.ProjectQuota{ProjectID: projectID}, nil
		},
	}, &mockQueue{}, nil)

	out, err := srv.handleTriggerDryRun(context.Background(), "job-1", TriggerRequest{
		Payload: json.RawMessage(`{"b":2,"a":1}`),
	})
	require.Nil(t, out)

	var rawErr *rawStatusError
	require.ErrorAs(
		t, err, &rawErr)
	require.Equal(t, http.StatusOK,
		rawErr.status,
	)

	result, ok := rawErr.body.(*DryRunValidationResult)
	require.True(
		t, ok)
	require.False(t, result.Job ==
		nil || result.
		Job.ID !=
		"job-1")
	require.Equal(t, `{"a":1,"b":2}`,
		string(result.Payload))
	require.NotEmpty(t, result.
		PayloadHash,
	)
}

func TestHandleTriggerDryRunMapsValidationErrorToBadRequest(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{
		GetJobFunc: func(_ context.Context, jobID string) (*domain.Job, error) {
			return &domain.Job{ID: jobID, ProjectID: "project-1", Enabled: false, TimeoutSecs: 60}, nil
		},
	}, &mockQueue{}, nil)

	_, err := srv.handleTriggerDryRun(context.Background(), "job-1", TriggerRequest{})
	var statusErr huma.StatusError
	require.ErrorAs(
		t, err, &statusErr)
	require.Equal(t, http.StatusBadRequest,

		statusErr.GetStatus())
	require.Contains(
		t, err.Error(), "job is disabled")
}

func TestDryRunValidationWarningsReportsDedupRun(t *testing.T) {
	t.Parallel()

	payload := json.RawMessage(`{"customer":"acme"}`)
	job := &domain.Job{ID: "job-1", DedupWindowSecs: 60}
	ms := &APIStoreMock{
		FindRecentRunByPayloadFunc: func(_ context.Context, jobID string, gotPayload json.RawMessage, window time.Duration) (*domain.JobRun, error) {
			require.Equal(t, job.ID, jobID)
			require.Equal(t, string(payload), string(gotPayload))
			require.Equal(t, time.Minute, window)

			return &domain.JobRun{ID: "run-existing"}, nil
		},
	}
	srv := &Server{store: ms}

	warnings, err := srv.dryRunValidationWarnings(context.Background(), job, payload)
	require.NoError(t, err)
	require.False(t, len(warnings) !=
		1 || !strings.Contains(warnings[0], "run-existing"))
}

func TestDryRunValidationWarningsSkipsDedupWhenDisabled(t *testing.T) {
	t.Parallel()

	srv := &Server{store: &APIStoreMock{
		FindRecentRunByPayloadFunc: func(context.Context, string, json.RawMessage, time.Duration) (*domain.JobRun, error) {
			require.Fail(t,

				"dedup lookup must not run when dedup window is disabled")
			return nil, nil
		},
	}}

	warnings, err := srv.dryRunValidationWarnings(context.Background(), &domain.Job{ID: "job-1"}, nil)
	require.NoError(t, err)
	require.Empty(t,
		warnings)
}

func TestDryRunJobInfoNilSafe(t *testing.T) {
	t.Parallel()
	require.Nil(t, dryRunJobInfo(nil, TriggerRequest{}))
}
