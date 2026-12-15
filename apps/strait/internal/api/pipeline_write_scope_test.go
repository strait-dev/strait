package api

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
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

// recordingEnds is a pipeline callback that records the project of each end of runs.
func recordingEnds(recorded *writeScopes) *mockPipelineTrigger {
	return &mockPipelineTrigger{
		endRunsFn: func(_ context.Context, scope store.ProjectScope, ids []string, _ domain.PipelineRunEnd) ([]string, error) {
			recorded.add(scope)
			return ids, nil
		},
	}
}

func TestDB008_PipelineRunWritesCarryTheRunsProject(t *testing.T) {
	t.Parallel()

	recorded := &writeScopes{}
	ms := &APIStoreMock{
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: id, PipelineID: "wf-1", ProjectID: "proj-9", Status: domain.WfStatusRunning}, nil
		},
	}
	srv := newPipelineTestServerWithCallback(t, ms, &mockQueue{}, &mockPublisher{}, recordingEnds(recorded), nil)

	// An internal caller names no project, so the scope comes from the run it checked.
	_, err := srv.handleCancelPipelineRun(context.Background(), &CancelPipelineRunInput{PipelineRunID: "wr-1"})
	require.NoError(t, err)
	assert.Equal(t, []string{"proj-9"}, recorded.all())
}

func TestDB008_BulkPipelineRunCancelCarriesTheCallersProject(t *testing.T) {
	t.Parallel()

	recorded := &writeScopes{}
	srv := newPipelineTestServerWithCallback(t, &APIStoreMock{}, &mockQueue{}, &mockPublisher{}, recordingEnds(recorded), nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-3")

	_, err := srv.handleBulkCancelPipelineRuns(ctx, &BulkCancelPipelineRunsInput{
		Body: BulkCancelPipelineRunsRequest{PipelineRunIDs: []string{"wr-1"}},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"proj-3"}, recorded.all())

	t.Run("DB-013 an internal caller with no project is refused before any write", func(t *testing.T) {
		t.Parallel()
		recorded := &writeScopes{}
		srv := newPipelineTestServerWithCallback(t, &APIStoreMock{}, &mockQueue{}, &mockPublisher{}, recordingEnds(recorded), nil)
		_, err := srv.handleBulkCancelPipelineRuns(context.Background(), &BulkCancelPipelineRunsInput{
			Body: BulkCancelPipelineRunsRequest{PipelineRunIDs: []string{"wr-1"}},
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
