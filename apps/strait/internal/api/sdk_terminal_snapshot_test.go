package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

type snapshotCallback struct {
	PipelineCallback

	got *domain.JobRun
}

func (c *snapshotCallback) OnJobRunTerminal(_ context.Context, run *domain.JobRun) error {
	cp := *run
	if run.FinishedAt != nil {
		finished := *run.FinishedAt
		cp.FinishedAt = &finished
	}
	cp.Result = append([]byte(nil), run.Result...)
	c.got = &cp
	return nil
}

func TestSDKTerminal_PipelineCallbackSeesCompletedOutcome(t *testing.T) {
	t.Parallel()
	var updated atomic.Bool
	run := &domain.JobRun{ID: "run-1", JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning}
	updatedRun := *run
	updatedRun.Status = domain.RunStateCompleted
	updatedRun.Result = []byte(`{"ok":true}`)

	ms := &APIStoreMock{
		GetRunFunc: func(context.Context, string) (*domain.JobRun, error) {
			if updated.Load() {
				return &updatedRun, nil
			}
			return run, nil
		},
		UpdateRunStatusScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, _, _ domain.RunStateName, _ map[string]any) error {
			updated.Store(true)
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	cb := &snapshotCallback{}
	srv.pipelineCallback = cb

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/complete", "run-1", `{"result":{"ok":true}}`))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NotNil(t, cb.got)
	assert.Equal(t, domain.RunStateCompleted, cb.got.Status)
	assert.Equal(t, `{"ok":true}`, string(cb.got.Result))
	assert.NotNil(t, cb.got.FinishedAt)
	assert.Empty(t, cb.got.FailureReason)
}

func TestSDKTerminal_PipelineCallbackSeesFailedOutcome(t *testing.T) {
	t.Parallel()
	var updated atomic.Bool
	run := &domain.JobRun{ID: "run-1", JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning}
	updatedRun := *run
	updatedRun.Status = domain.RunStateFailed
	updatedRun.Error = "sdk failed"
	updatedRun.FailureReason = domain.FailureReasonJobError

	ms := &APIStoreMock{
		GetRunFunc: func(context.Context, string) (*domain.JobRun, error) {
			if updated.Load() {
				return &updatedRun, nil
			}
			return run, nil
		},
		UpdateRunStatusScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, _, _ domain.RunStateName, _ map[string]any) error {
			updated.Store(true)
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	cb := &snapshotCallback{}
	srv.pipelineCallback = cb

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/fail", "run-1", `{"error":"sdk failed"}`))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NotNil(t, cb.got)
	assert.Equal(t, domain.RunStateFailed, cb.got.Status)
	assert.Equal(t, "sdk failed", cb.got.Error)
	assert.Equal(t, domain.FailureReasonJobError, cb.got.FailureReason)
	assert.NotNil(t, cb.got.FinishedAt)
}
