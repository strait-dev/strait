//go:build integration

package rest

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// TestRunsRead_REST563 reads a run of each kind on the one path, with the block of its own kind only.
func TestRunsRead_REST563(t *testing.T) {
	k := newKindRuns(t)
	other := testutil.ID("run-kinds-other")
	require.NoError(t, k.admin.CreateProject(t.Context(), &domain.Project{ID: other, OrgID: "org-other", Name: "other"}))
	targets := map[domain.RunKind]string{
		domain.RunKindJob: k.job.ID, domain.RunKindPipeline: k.pipeline, domain.RunKindWorkflow: k.workflow,
	}

	for kind, status := range allRunKinds {
		t.Run(string(kind), func(t *testing.T) {
			id := k.run(t, kind)

			run := runOf(t, k.internal(http.MethodGet, "/v2/runs/"+id, k.project, ""), http.StatusOK)

			assert.Equal(t, id, run.ID)
			assert.Equal(t, kind, run.Kind)
			assert.Equal(t, status, run.Status)
			assert.Equal(t, k.project, run.ProjectID)
			assert.Equal(t, kind, run.Target.Kind)
			assert.Equal(t, targets[kind], run.Target.ID)
			assert.False(t, run.CreatedAt.IsZero())
			assert.Equal(t, kind == domain.RunKindJob, run.Job != nil)
			assert.Equal(t, kind == domain.RunKindPipeline, run.Pipeline != nil)
			assert.Equal(t, kind != domain.RunKindPipeline, run.Attempt == 1, "only a run Strait makes calls for has an attempt")
			if kind == domain.RunKindWorkflow {
				assert.Equal(t, "v1", run.Target.CodeVersion)
				assert.JSONEq(t, `{"order":1}`, string(run.Payload))
			}

			elsewhere := assertRefused(t, k.internal(http.MethodGet, "/v2/runs/"+id, other, ""), http.StatusNotFound, ErrorCodeNotFound)
			missing := assertRefused(t, k.internal(http.MethodGet, "/v2/runs/"+domain.NewIDString(), other, ""), http.StatusNotFound, ErrorCodeNotFound)
			assert.Equal(t, missing.Message, elsewhere.Message, "a run of another project reads as one that does not exist")
		})
	}
}
