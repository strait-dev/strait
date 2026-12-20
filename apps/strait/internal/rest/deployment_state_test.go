package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestBUN067_PromoteOfAnUnfinalizedDeploymentIsAConflict(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		PromoteDeploymentVersionFunc: func(context.Context, string, string, string, string) (*domain.DeploymentVersion, error) {
			return nil, store.ErrDeploymentVersionNotFinalized
		},
		RollbackDeploymentVersionFunc: func(context.Context, string, string, string, string) (*domain.DeploymentVersion, error) {
			return nil, store.ErrDeploymentVersionNotFinalized
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	for _, action := range []string{"promote", "rollback"} {
		t.Run("BUN-067 BUN-069 "+action+" of a draft returns 409", func(t *testing.T) {
			t.Parallel()
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/deployments/dep-1/"+action, `{"project_id":"proj-1","environment":"production"}`))
			require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "finalized")
		})
	}
}
