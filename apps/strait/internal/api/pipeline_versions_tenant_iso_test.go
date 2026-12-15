//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestTenantIso_PipelineVersions_List_RejectsCrossProject ensures listing
// versions of a pipeline in another project returns 404 instead of leaking
// the version history.
func TestTenantIso_PipelineVersions_List_RejectsCrossProject(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-bbb"}, nil
		},
		ListPipelineVersionsFunc: func(_ context.Context, _ string, _ int) ([]domain.PipelineVersion, error) {
			require.Fail(t,

				"ListPipelineVersions must not be called for cross-project access")
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	_, err := srv.handleListPipelineVersions(ctx, &ListPipelineVersionsInput{PipelineID: "wf-foreign"})
	require.True(
		t, isHumaStatusError(err,

			http.StatusNotFound))
}

// TestTenantIso_PipelineVersions_Diff_RejectsCrossProject ensures the diff
// endpoint cannot be used to compare versions of a pipeline that belongs
// to another project.
func TestTenantIso_PipelineVersions_Diff_RejectsCrossProject(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-bbb"}, nil
		},
		GetPipelineVersionByVersionIDFunc: func(_ context.Context, _ string, _ string) (*domain.PipelineVersion, error) {
			require.Fail(t,

				"GetPipelineVersionByVersionID must not be called for cross-project access")
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	_, err := srv.handlePipelineVersionDiff(ctx, &PipelineVersionDiffInput{
		PipelineID:    "wf-foreign",
		FromVersionID: "v1",
		ToVersionID:   "v2",
	})
	require.True(
		t, isHumaStatusError(err,

			http.StatusNotFound))
}

// TestTenantIso_PipelineVersions_Impact_RejectsCrossProject covers the
// impact endpoint which previously could leak run counts pinned to a
// foreign pipeline's version.
func TestTenantIso_PipelineVersions_Impact_RejectsCrossProject(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) {
			return &domain.Pipeline{ID: id, ProjectID: "proj-bbb"}, nil
		},
		GetPipelineVersionByVersionIDFunc: func(_ context.Context, _ string, _ string) (*domain.PipelineVersion, error) {
			require.Fail(t,

				"GetPipelineVersionByVersionID must not be called for cross-project access")
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	_, err := srv.handlePipelineVersionImpact(ctx, &PipelineVersionImpactInput{
		PipelineID: "wf-foreign",
		VersionID:  "v1",
	})
	require.True(
		t, isHumaStatusError(err,

			http.StatusNotFound))
}
