package api

import (
	"context"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeScopes collects the project of each scoped write a handler makes.
type writeScopes struct {
	mu       sync.Mutex
	projects []string
}

func (w *writeScopes) add(scope store.TenantScope) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.projects = append(w.projects, scope.ProjectID())
}

func (w *writeScopes) all() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]string(nil), w.projects...)
}

func TestDB008_WorkflowRunWritesCarryTheRunsProject(t *testing.T) {
	t.Parallel()

	recorded := &writeScopes{}
	ms := &APIStoreMock{
		GetWorkflowRunFunc: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: id, WorkflowID: "wf-1", ProjectID: "proj-9", Status: domain.WfStatusRunning}, nil
		},
		UpdateWorkflowRunStatusScopedFunc: func(_ context.Context, scope store.ProjectScope, _ string, _, _ domain.WorkflowRunStatus, _ map[string]any) error {
			recorded.add(scope)
			return nil
		},
		CancelNonTerminalStepRunsScopedFunc: func(_ context.Context, scope store.ProjectScope, _ string, _ time.Time, _ string) (int64, error) {
			recorded.add(scope)
			return 0, nil
		},
		CancelJobRunsByWorkflowRunScopedFunc: func(_ context.Context, scope store.ProjectScope, _ string, _ time.Time, _ string) (int64, error) {
			recorded.add(scope)
			return 0, nil
		},
		CancelEventTriggersByWorkflowRunScopedFunc: func(_ context.Context, scope store.TenantScope, _ string) (int64, error) {
			recorded.add(scope)
			return 0, nil
		},
	}
	srv := newWorkflowTestServer(t, ms, &mockQueue{}, &mockPublisher{}, nil)

	// An internal caller names no project, so the scope comes from the run it checked.
	_, err := srv.handleCancelWorkflowRun(context.Background(), &CancelWorkflowRunInput{WorkflowRunID: "wr-1"})
	require.NoError(t, err)
	assert.Equal(t, []string{"proj-9", "proj-9", "proj-9", "proj-9"}, recorded.all())
}

func TestDB008_BulkWorkflowRunCancelCarriesTheCallersProject(t *testing.T) {
	t.Parallel()

	recorded := &writeScopes{}
	ms := &APIStoreMock{
		BulkCancelWorkflowRunsScopedFunc: func(_ context.Context, scope store.ProjectScope, ids []string, _ time.Time) ([]string, error) {
			recorded.add(scope)
			return ids, nil
		},
		CancelNonTerminalStepRunsScopedFunc: func(_ context.Context, scope store.ProjectScope, _ string, _ time.Time, _ string) (int64, error) {
			recorded.add(scope)
			return 0, nil
		},
		CancelJobRunsByWorkflowRunScopedFunc: func(_ context.Context, scope store.ProjectScope, _ string, _ time.Time, _ string) (int64, error) {
			recorded.add(scope)
			return 0, nil
		},
	}
	srv := newWorkflowTestServer(t, ms, &mockQueue{}, &mockPublisher{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-3")

	_, err := srv.handleBulkCancelWorkflowRuns(ctx, &BulkCancelWorkflowRunsInput{
		Body: BulkCancelWorkflowRunsRequest{WorkflowRunIDs: []string{"wr-1"}},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"proj-3", "proj-3", "proj-3"}, recorded.all())

	t.Run("DB-013 an internal caller with no project is refused before any write", func(t *testing.T) {
		t.Parallel()
		recorded := &writeScopes{}
		ms := &APIStoreMock{BulkCancelWorkflowRunsScopedFunc: func(_ context.Context, scope store.ProjectScope, ids []string, _ time.Time) ([]string, error) {
			recorded.add(scope)
			return ids, nil
		}}
		srv := newWorkflowTestServer(t, ms, &mockQueue{}, &mockPublisher{}, nil)
		_, err := srv.handleBulkCancelWorkflowRuns(context.Background(), &BulkCancelWorkflowRunsInput{
			Body: BulkCancelWorkflowRunsRequest{WorkflowRunIDs: []string{"wr-1"}},
		})
		require.Error(t, err)
		assert.Empty(t, recorded.all())
	})
}

func TestDB008_BulkCancelByFilterKeepsAnEnvironmentKeyInItsEnvironment(t *testing.T) {
	t.Parallel()

	var got store.TenantScope
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-1", EnvironmentID: "env-prod"}, nil
		},
		BulkCancelByFilterScopedFunc: func(_ context.Context, scope store.TenantScope, _ store.BulkCancelFilter, _ time.Time, _ string) ([]string, error) {
			got = scope
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	_, err := srv.handleBulkCancelAll(envScopedRunCtx(), &BulkCancelAllInput{Body: BulkCancelAllRequest{JobID: "job-1"}})
	require.NoError(t, err)
	bound, ok := got.(store.Scope)
	require.True(t, ok, "an environment key must cancel under an environment scope, got %T", got)
	assert.Equal(t, "env-prod", bound.EnvironmentID())
	assert.Equal(t, "proj-1", bound.ProjectID())
}
