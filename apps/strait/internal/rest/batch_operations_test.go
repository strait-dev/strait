package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// handleGetBatchOperation tests.

func TestHandleGetBatchOperation_Success(t *testing.T) {
	t.Parallel()

	dom := &domain.BatchOperation{
		ID:           "batch-1",
		ProjectID:    "proj-1",
		JobID:        "job-1",
		ItemCount:    3,
		CreatedCount: 3,
		CreatedAt:    time.Now(),
	}

	srv := newTestServer(t, &APIStoreMock{
		GetBatchOperationFunc: func(_ context.Context, scope store.TenantScope, batchID string) (*domain.BatchOperation, error) {
			projectID := scope.ProjectID()
			if batchID != "batch-1" || projectID != "proj-1" {
				return nil, fmt.Errorf("unexpected args: %s, %s", batchID, projectID)
			}
			return dom, nil
		},
	}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	req := authedProjectRequest(http.MethodGet, "/v2/bulk-triggers/batch-1", "", "proj-1")
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var got domain.BatchOperation
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&got))
	require.Equal(t, "batch-1", got.
		ID)
}

func TestHandleGetBatchOperation_NotFound(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{
		GetBatchOperationFunc: func(_ context.Context, _ store.TenantScope, _ string) (*domain.BatchOperation, error) {
			return nil, store.ErrBatchOperationNotFound
		},
	}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	req := authedProjectRequest(http.MethodGet, "/v2/bulk-triggers/batch-999", "", "proj-1")
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

// handleListBatchOperations tests.

func TestHandleListBatchOperations_Success(t *testing.T) {
	t.Parallel()

	now := time.Now()
	ops := []domain.BatchOperation{
		{ID: "batch-1", ProjectID: "proj-1", JobID: "job-1", ItemCount: 3, CreatedCount: 3, CreatedAt: now},
		{ID: "batch-2", ProjectID: "proj-1", JobID: "job-2", ItemCount: 5, CreatedCount: 2, CreatedAt: now.Add(-time.Minute)},
	}

	srv := newTestServer(t, &APIStoreMock{
		ListBatchOperationsFunc: func(_ context.Context, scope store.TenantScope, _ int, _ *domain.PageCursor) ([]domain.BatchOperation, error) {
			projectID := scope.ProjectID()
			if projectID != "proj-1" {
				return nil, fmt.Errorf("unexpected project_id: %s", projectID)
			}
			return ops, nil
		},
	}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	req := authedProjectRequest(http.MethodGet, "/v2/bulk-triggers", "", "proj-1")
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var got []domain.BatchOperation
	decodePaginatedList(t, w.Body.Bytes(), &got)
	require.Len(t,
		got, 2)
}

// handleBulkCancelAll tests.

// handleBulkCancelPipelineRuns tests.

// handleListRuns payload_contains filter tests.

func TestHandleListRuns_PayloadContainsFilter(t *testing.T) {
	t.Parallel()

	var capturedPayload json.RawMessage

	srv := newTestServer(t, &APIStoreMock{
		ListRunsByProjectFunc: func(_ context.Context, _ string, _ *domain.RunStateName, _, _, _, _ *string, payloadContains json.RawMessage, _ *domain.ExecutionMode, _ *domain.FailureReason, _ int, _ *domain.PageCursor) ([]domain.JobRun, error) {
			capturedPayload = payloadContains
			return []domain.JobRun{}, nil
		},
	}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	req := authedProjectRequest(http.MethodGet, `/v2/runs?payload_contains={"key":"val"}`, "", "proj-1")
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)
	require.NotNil(t, capturedPayload)

	var parsed map[string]string
	require.NoError(t, json.Unmarshal(capturedPayload,

		&parsed))
	require.Equal(t, "val", parsed["key"])
}
