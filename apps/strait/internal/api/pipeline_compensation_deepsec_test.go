//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestCompensatePipelineRun_EnqueuesCompensationJobs(t *testing.T) {
	t.Parallel()

	now := time.Now()
	wfRun := &domain.PipelineRun{
		ID:              "wfr-compensate",
		PipelineID:      "wf-compensate",
		ProjectID:       "proj-compensate",
		Status:          domain.WfStatusFailed,
		PipelineVersion: 1,
		Tags:            map[string]string{"env": "prod"},
	}
	steps := []domain.PipelineStep{{
		ID:                      "step-charge",
		PipelineID:              wfRun.PipelineID,
		StepRef:                 "charge-card",
		CompensationJobID:       "job-refund",
		CompensationTimeoutSecs: 45,
	}}
	stepRuns := []domain.PipelineStepRun{{
		ID:            "wsr-charge",
		PipelineRunID: wfRun.ID,
		StepRef:       "charge-card",
		Status:        domain.StepCompleted,
		Output:        json.RawMessage(`{"charge_id":"ch_123"}`),
		FinishedAt:    &now,
	}}

	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			require.Equal(t, wfRun.ID, id)

			return wfRun, nil
		},
		ListStepsByPipelineVersionFunc: func(_ context.Context, pipelineID string, version int) ([]domain.PipelineStep, error) {
			require.False(t, pipelineID !=
				wfRun.PipelineID ||
				version != wfRun.
					PipelineVersion,
			)

			return steps, nil
		},
		ListStepRunsByPipelineRunFunc: func(_ context.Context, pipelineRunID string, _ int, _ *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			require.Equal(t, wfRun.ID, pipelineRunID)

			return stepRuns, nil
		},
		UpdatePipelineRunStatusScopedFunc: func(_ context.Context, _ store.ProjectScope, id string, from, to domain.PipelineRunStatus, _ map[string]any) error {
			require.False(t, id != wfRun.ID ||
				from !=
					domain.WfStatusFailed ||
				to !=
					domain.WfStatusCompensating,
			)

			return nil
		},
		AppendAuditEventsFunc: perAuditEvent(func(context.Context, *domain.AuditEvent) error { return nil }),
		GetProjectQuotaFunc: func(context.Context, store.ProjectScope) (*store.ProjectQuota, error) {
			return nil, nil
		},
	}

	var enqueued []*domain.JobRun
	q := &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		enqueued = append(enqueued, run)
		return nil
	}}
	srv := newTestServer(t, ms, q, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/pipeline-runs/wfr-compensate/compensate", "", "proj-compensate"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.Len(t,
		enqueued, 1)

	got := enqueued[0]
	require.False(t, got.JobID !=
		"job-refund" ||
		got.ProjectID !=
			"proj-compensate",
	)
	require.False(t, got.TriggeredBy !=
		domain.
			TriggerPipeline || got.
		CreatedBy !=
		"system:pipeline-compensation",
	)
	require.False(t, got.Metadata[domain.RunMetadataCompensationRunID] == "" ||
		got.Metadata[domain.RunMetadataCompensationPipelineRunID] !=

			wfRun.ID || got.Metadata[domain.RunMetadataCompensationStepRef] != "charge-card",
	)
	require.Equal(t, "prod", got.Tags["env"])
	require.Equal(t, 45, got.TimeoutSecsOverride)

	var payload map[string]any
	require.NoError(t, json.Unmarshal(got.Payload,
		&payload))
	require.False(t, payload["pipeline_run_id"] != wfRun.ID || payload["step_ref"] !=
		"charge-card",
	)
}
