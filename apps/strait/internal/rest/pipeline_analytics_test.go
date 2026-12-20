package rest

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func mockAPIStoreWithPipeline(projectID string) *APIStoreMock {
	return &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: projectID}, nil
		},
	}
}

func TestHandlePipelineStepDurations_Success(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetPipelineStepDurationsFunc: func(_ context.Context, _, pipelineID string, _, _ time.Time) ([]store.StepDuration, error) {
			require.Equal(t, "wf-1",
				pipelineID)

			return []store.StepDuration{
				{StepRef: "step-a", AvgMs: 500, P95Ms: 1200, Count: 50, FailureRate: 0.02},
			}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, mockAPIStoreWithPipeline("proj-1"), ms, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("pipeline-step-durations", validFrom(), validTo(), "pipeline_id", "wf-1"), "", "proj-1"))
	require.Equal(t, 200, w.
		Code)
}

func TestHandlePipelineStepDurations_MissingParams(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", "/v2/analytics/pipeline-step-durations?pipeline_id=wf-1", "", "proj-1"))
	require.Equal(t, 400, w.
		Code)
}

func TestHandlePipelineStepDurations_StoreError(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetPipelineStepDurationsFunc: func(_ context.Context, _, _ string, _, _ time.Time) ([]store.StepDuration, error) {
			return nil, errors.New("db error")
		},
	}
	srv := newTestServerWithAnalytics(t, mockAPIStoreWithPipeline("proj-1"), ms, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("pipeline-step-durations", validFrom(), validTo(), "pipeline_id", "wf-1"), "", "proj-1"))
	require.Equal(t, 500, w.
		Code)
}

func TestHandlePipelineCompletionRates_Success(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetPipelineCompletionRatesFunc: func(_ context.Context, _ string, _, _ time.Time, bucket string) ([]store.PipelineCompletionBucket, error) {
			require.Equal(t, "day",
				bucket)

			return []store.PipelineCompletionBucket{
				{Period: "2026-01-01T00:00:00Z", Completed: 10, Failed: 2, TimedOut: 1},
			}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, ms, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("pipeline-completion-rates", validFrom(), validTo()), "", "proj-1"))
	require.Equal(t, 200, w.
		Code)
}

func TestHandlePipelineCompletionRates_InvalidBucket(t *testing.T) {
	t.Parallel()
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, &AnalyticsStoreMock{}, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("pipeline-completion-rates", validFrom(), validTo(), "bucket", "month"), "", "proj-1"))
	require.Equal(t, 400, w.
		Code)
}

func TestHandlePipelineAnalyticsSummary_Success(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetPipelineSummaryFunc: func(_ context.Context, _ string, _, _ time.Time) (*store.PipelineSummary, error) {
			return &store.PipelineSummary{
				Total: 50, Completed: 45, Failed: 5, SuccessRate: 0.9, AvgDurationMs: 30000,
			}, nil
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, ms, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("pipeline-summary", validFrom(), validTo()), "", "proj-1"))
	require.Equal(t, 200, w.
		Code)
}

func TestHandlePipelineAnalyticsSummary_StoreError(t *testing.T) {
	t.Parallel()
	ms := &AnalyticsStoreMock{
		GetPipelineSummaryFunc: func(_ context.Context, _ string, _, _ time.Time) (*store.PipelineSummary, error) {
			return nil, errors.New("db error")
		},
	}
	srv := newTestServerWithAnalytics(t, &APIStoreMock{}, ms, &mockQueue{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest("GET", analyticsURL("pipeline-summary", validFrom(), validTo()), "", "proj-1"))
	require.Equal(t, 500, w.
		Code)
}
