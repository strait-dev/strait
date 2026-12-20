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

type scopeRecordingStore struct {
	*checkpointActiveRunMock

	project string
}

var _ activeRunMutationStore = (*scopeRecordingStore)(nil)

func (m *scopeRecordingStore) GetRunTokenState(context.Context, string) (store.RunTokenState, error) {
	return fakeRunTokenState(domain.RunStateRunning, 1, "project-of-the-run", nil)
}

func (m *scopeRecordingStore) CreateRunCheckpointForActiveRun(_ context.Context, scope store.ProjectScope, _ *domain.RunCheckpoint, _ int) error {
	m.project = scope.ProjectID()
	return nil
}

// A run token's write is scoped by the project of the token's run, whatever the request says.
func TestDB008_RunTokenWriteIsScopedByTheTokensRun(t *testing.T) {
	t.Parallel()

	ms := &scopeRecordingStore{checkpointActiveRunMock: &checkpointActiveRunMock{APIStoreMock: &APIStoreMock{}}}
	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

	w := httptest.NewRecorder()
	r := sdkRequest(t, http.MethodPost, "/v2/sdk/runs/run-123/checkpoints", "run-123", `{"state":{"cursor":1}}`)
	r.Header.Set("X-Project-Id", "another-project")
	srv.ServeHTTP(w, r)

	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	assert.Equal(t, "project-of-the-run", ms.project)
}
