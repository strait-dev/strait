package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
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
	srv.ServeHTTP(w, sdkRequest(t, http.MethodPost, "/v2/sdk/runs/run-1/complete", "run-1", `{"result":{"ok":true}}`))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NotNil(t, cb.got)
	assert.Equal(t, domain.RunStateCompleted, cb.got.Status)
	assert.Equal(t, `{"ok":true}`, string(cb.got.Result))
	assert.NotNil(t, cb.got.FinishedAt)
	assert.Empty(t, cb.got.FailureReason)
}

func TestSDKTerminal_PipelineStepWithALargeResult_PIPE051(t *testing.T) {
	t.Parallel()
	large := payloadOf(domain.InlineValueLimit + 1)
	ref := domain.ValueRef{Key: "values/mine", Size: 1 << 20, SHA256: strings.Repeat("ab", 32)}
	document, err := json.Marshal(ref)
	require.NoError(t, err)

	for name, tc := range map[string]struct {
		body   string
		stored int
	}{
		"PIPE-051 a step can complete with a reference":        {body: `{"result_ref":` + string(document) + `}`},
		"PIPE-051 a large result of a step becomes one stored": {body: `{"result":` + large + `}`, stored: 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var fields map[string]any
			ms := &APIStoreMock{
				GetRunFunc: func(context.Context, string) (*domain.JobRun, error) {
					return &domain.JobRun{ID: "run-1", JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning, PipelineStepRunID: "step-1"}, nil
				},
				UpdateRunStatusScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, _, _ domain.RunStateName, got map[string]any) error {
					fields = got
					return nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
			cb := &snapshotCallback{}
			srv.pipelineCallback = cb
			values := &takingValues{}
			srv.values = values

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, sdkRequest(t, http.MethodPost, "/v2/sdk/runs/run-1/complete", "run-1", tc.body))

			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.Len(t, values.taken, 1, "the run owns the value before it ends")
			assert.Equal(t, tc.stored, values.count())
			assert.Equal(t, &values.taken[0], fields["result_ref"])
			assert.NotContains(t, fields, "result")
			require.NotNil(t, cb.got)
			assert.Equal(t, &values.taken[0], cb.got.ResultRef, "the pipeline hears of the value")
			assert.Empty(t, cb.got.Result)
		})
	}
}

// takingValues records what the runs take.
type takingValues struct {
	memoryValues

	taken []domain.ValueRef
}

func (v *takingValues) TakeResult(_ context.Context, _ store.ValueOwner, ref domain.ValueRef) error {
	v.taken = append(v.taken, ref)
	return nil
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
	srv.ServeHTTP(w, sdkRequest(t, http.MethodPost, "/v2/sdk/runs/run-1/fail", "run-1", `{"error":"sdk failed"}`))
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NotNil(t, cb.got)
	assert.Equal(t, domain.RunStateFailed, cb.got.Status)
	assert.Equal(t, "sdk failed", cb.got.Error)
	assert.Equal(t, domain.FailureReasonJobError, cb.got.FailureReason)
	assert.NotNil(t, cb.got.FinishedAt)
}
