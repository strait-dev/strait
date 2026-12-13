package api

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// readScopeStore records the project of each scoped read of a workflow's steps, versions and step
// runs, and answers the rest as its mock does.
type readScopeStore struct {
	*APIStoreMock

	recorded *writeScopes
}

func (r readScopeStore) ListStepsByWorkflowScoped(ctx context.Context, scope store.ProjectScope, workflowID string) ([]domain.WorkflowStep, error) {
	r.recorded.add(scope)
	return r.APIStoreMock.ListStepsByWorkflowScoped(ctx, scope, workflowID)
}

func (r readScopeStore) ListStepsByWorkflowVersionScoped(ctx context.Context, scope store.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error) {
	r.recorded.add(scope)
	return r.APIStoreMock.ListStepsByWorkflowVersionScoped(ctx, scope, workflowID, version)
}

func (r readScopeStore) ListStepRunsByWorkflowRunScoped(ctx context.Context, scope store.TenantScope, workflowRunID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowStepRun, error) {
	r.recorded.add(scope)
	return r.APIStoreMock.ListStepRunsByWorkflowRunScoped(ctx, scope, workflowRunID, limit, cursor)
}

func (r readScopeStore) ListWorkflowVersionsScoped(ctx context.Context, scope store.ProjectScope, workflowID string, limit int) ([]domain.WorkflowVersion, error) {
	r.recorded.add(scope)
	return r.APIStoreMock.ListWorkflowVersionsScoped(ctx, scope, workflowID, limit)
}

func (r readScopeStore) GetWorkflowVersionByVersionIDScoped(ctx context.Context, scope store.ProjectScope, workflowID, versionID string) (*domain.WorkflowVersion, error) {
	r.recorded.add(scope)
	return r.APIStoreMock.GetWorkflowVersionByVersionIDScoped(ctx, scope, workflowID, versionID)
}

func (r readScopeStore) ListActiveWorkflowVersionsScoped(ctx context.Context, scope store.ProjectScope, workflowID string) ([]store.ActiveVersion, error) {
	r.recorded.add(scope)
	return r.APIStoreMock.ListActiveWorkflowVersionsScoped(ctx, scope, workflowID)
}

// TestDB004_WorkflowChildReadsCarryTheParentsProject covers DB-004 for the reads under a workflow or
// a workflow run: an internal caller that names no project still reads steps, versions and step runs
// inside the project of the parent row it checked.
//
//nolint:tparallel // the cases share one recorder of scopes.
func TestDB004_WorkflowChildReadsCarryTheParentsProject(t *testing.T) {
	t.Parallel()

	recorded := &writeScopes{}
	ms := &APIStoreMock{
		GetWorkflowFunc: func(_ context.Context, id string) (*domain.Workflow, error) {
			return &domain.Workflow{ID: id, ProjectID: "proj-9", Version: 1}, nil
		},
		GetWorkflowRunFunc: func(_ context.Context, id string) (*domain.WorkflowRun, error) {
			return &domain.WorkflowRun{ID: id, WorkflowID: "wf-1", ProjectID: "proj-9", Status: domain.WfStatusRunning}, nil
		},
		ListStepsByWorkflowFunc: func(context.Context, string) ([]domain.WorkflowStep, error) {
			return nil, nil
		},
		ListStepsByWorkflowVersionFunc: func(context.Context, string, int) ([]domain.WorkflowStep, error) {
			return nil, nil
		},
		ListStepRunsByWorkflowRunFunc: func(context.Context, string, int, *domain.PageCursor) ([]domain.WorkflowStepRun, error) {
			return nil, nil
		},
		ListWorkflowVersionsFunc: func(context.Context, string, int) ([]domain.WorkflowVersion, error) {
			return nil, nil
		},
		GetWorkflowVersionByVersionIDFunc: func(_ context.Context, _, versionID string) (*domain.WorkflowVersion, error) {
			return &domain.WorkflowVersion{VersionID: versionID, Version: 1}, nil
		},
		ListActiveWorkflowVersionsFunc: func(context.Context, string) ([]store.ActiveVersion, error) {
			return nil, nil
		},
	}
	srv := newWorkflowTestServer(t, readScopeStore{APIStoreMock: ms, recorded: recorded}, &mockQueue{}, &mockPublisher{}, nil)
	ctx := context.Background()

	cases := []struct {
		name string
		call func() error
	}{
		{"steps of a workflow", func() error {
			_, err := srv.handleGetWorkflow(ctx, &GetWorkflowInput{WorkflowID: "wf-1"})
			return err
		}},
		{"versions of a workflow", func() error {
			_, err := srv.handleListWorkflowVersions(ctx, &ListWorkflowVersionsInput{WorkflowID: "wf-1"})
			return err
		}},
		{"a workflow version", func() error {
			_, err := srv.handleGetWorkflowVersion(ctx, &GetWorkflowVersionInput{WorkflowID: "wf-1", VersionID: "v-1"})
			return err
		}},
		{"steps of a workflow version", func() error {
			_, err := srv.handleListWorkflowVersionSteps(ctx, &ListWorkflowVersionStepsInput{WorkflowID: "wf-1", VersionID: "v-1"})
			return err
		}},
		{"active versions of a workflow", func() error {
			_, err := srv.handleGetActiveVersions(ctx, &GetActiveVersionsInput{WorkflowID: "wf-1"})
			return err
		}},
		{"step runs of a workflow run", func() error {
			_, err := srv.handleListWorkflowStepRuns(ctx, &ListWorkflowStepRunsInput{WorkflowRunID: "wr-1"})
			return err
		}},
		{"timeline of a workflow run", func() error {
			_, err := srv.handleGetWorkflowRunTimeline(ctx, &GetWorkflowRunTimelineInput{WorkflowRunID: "wr-1"})
			return err
		}},
	}
	//nolint:paralleltest // the cases share one recorder of scopes.
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := len(recorded.all())
			require.NoError(t, tc.call())
			got := recorded.all()[before:]
			require.NotEmpty(t, got, "the read must go through a scoped store method")
			for _, project := range got {
				assert.Equal(t, "proj-9", project)
			}
		})
	}
}
