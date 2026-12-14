package api

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// readScopeStore records the project of each scoped read of a pipeline's steps, versions and step
// runs, and answers the rest as its mock does.
type readScopeStore struct {
	*APIStoreMock

	recorded *writeScopes
}

func (r readScopeStore) ListStepsByPipelineScoped(ctx context.Context, scope store.ProjectScope, pipelineID string) ([]domain.PipelineStep, error) {
	r.recorded.add(scope)
	return r.APIStoreMock.ListStepsByPipelineScoped(ctx, scope, pipelineID)
}

func (r readScopeStore) ListStepsByPipelineVersionScoped(ctx context.Context, scope store.ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error) {
	r.recorded.add(scope)
	return r.APIStoreMock.ListStepsByPipelineVersionScoped(ctx, scope, pipelineID, version)
}

func (r readScopeStore) ListStepRunsByPipelineRunScoped(ctx context.Context, scope store.TenantScope, pipelineRunID string, limit int, cursor *domain.PageCursor) ([]domain.PipelineStepRun, error) {
	r.recorded.add(scope)
	return r.APIStoreMock.ListStepRunsByPipelineRunScoped(ctx, scope, pipelineRunID, limit, cursor)
}

func (r readScopeStore) ListPipelineVersionsScoped(ctx context.Context, scope store.ProjectScope, pipelineID string, limit int) ([]domain.PipelineVersion, error) {
	r.recorded.add(scope)
	return r.APIStoreMock.ListPipelineVersionsScoped(ctx, scope, pipelineID, limit)
}

func (r readScopeStore) GetPipelineVersionByVersionIDScoped(ctx context.Context, scope store.ProjectScope, pipelineID, versionID string) (*domain.PipelineVersion, error) {
	r.recorded.add(scope)
	return r.APIStoreMock.GetPipelineVersionByVersionIDScoped(ctx, scope, pipelineID, versionID)
}

func (r readScopeStore) ListActivePipelineVersionsScoped(ctx context.Context, scope store.ProjectScope, pipelineID string) ([]store.ActiveVersion, error) {
	r.recorded.add(scope)
	return r.APIStoreMock.ListActivePipelineVersionsScoped(ctx, scope, pipelineID)
}

// TestDB004_PipelineChildReadsCarryTheParentsProject covers DB-004 for the reads under a pipeline or
// a pipeline run: an internal caller that names no project still reads steps, versions and step runs
// inside the project of the parent row it checked.
//
//nolint:tparallel // the cases share one recorder of scopes.
func TestDB004_PipelineChildReadsCarryTheParentsProject(t *testing.T) {
	t.Parallel()

	recorded := &writeScopes{}
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-9", Version: 1}, nil
		},
		GetPipelineRunFunc: func(_ context.Context, id string) (*domain.PipelineRun, error) {
			return &domain.PipelineRun{ID: id, PipelineID: "wf-1", ProjectID: "proj-9", Status: domain.WfStatusRunning}, nil
		},
		ListStepsByPipelineFunc: func(context.Context, string) ([]domain.PipelineStep, error) {
			return nil, nil
		},
		ListStepsByPipelineVersionFunc: func(context.Context, string, int) ([]domain.PipelineStep, error) {
			return nil, nil
		},
		ListStepRunsByPipelineRunFunc: func(context.Context, string, int, *domain.PageCursor) ([]domain.PipelineStepRun, error) {
			return nil, nil
		},
		ListPipelineVersionsFunc: func(context.Context, string, int) ([]domain.PipelineVersion, error) {
			return nil, nil
		},
		GetPipelineVersionByVersionIDFunc: func(_ context.Context, _, versionID string) (*domain.PipelineVersion, error) {
			return &domain.PipelineVersion{VersionID: versionID, Version: 1}, nil
		},
		ListActivePipelineVersionsFunc: func(context.Context, string) ([]store.ActiveVersion, error) {
			return nil, nil
		},
	}
	srv := newPipelineTestServer(t, readScopeStore{APIStoreMock: ms, recorded: recorded}, &mockQueue{}, &mockPublisher{}, nil)
	ctx := context.Background()

	cases := []struct {
		name string
		call func() error
	}{
		{"steps of a pipeline", func() error {
			_, err := srv.handleGetPipeline(ctx, &GetPipelineInput{PipelineID: "wf-1"})
			return err
		}},
		{"versions of a pipeline", func() error {
			_, err := srv.handleListPipelineVersions(ctx, &ListPipelineVersionsInput{PipelineID: "wf-1"})
			return err
		}},
		{"a pipeline version", func() error {
			_, err := srv.handleGetPipelineVersion(ctx, &GetPipelineVersionInput{PipelineID: "wf-1", VersionID: "v-1"})
			return err
		}},
		{"steps of a pipeline version", func() error {
			_, err := srv.handleListPipelineVersionSteps(ctx, &ListPipelineVersionStepsInput{PipelineID: "wf-1", VersionID: "v-1"})
			return err
		}},
		{"active versions of a pipeline", func() error {
			_, err := srv.handleGetActiveVersions(ctx, &GetActiveVersionsInput{PipelineID: "wf-1"})
			return err
		}},
		{"step runs of a pipeline run", func() error {
			_, err := srv.handleListPipelineStepRuns(ctx, &ListPipelineStepRunsInput{PipelineRunID: "wr-1"})
			return err
		}},
		{"timeline of a pipeline run", func() error {
			_, err := srv.handleGetPipelineRunTimeline(ctx, &GetPipelineRunTimelineInput{PipelineRunID: "wr-1"})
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
