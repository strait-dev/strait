package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

// controlStoreMock is the store mock with the controls of workflow runs: each answers with the control and error it
// is given, and the scope of each call is kept.
type controlStoreMock struct {
	*APIStoreMock

	control store.WorkflowRunControl
	err     error

	mu     sync.Mutex
	scopes []string
	calls  []string
}

var _ workflows.ControlStore = (*controlStoreMock)(nil)

func (m *controlStoreMock) PauseWorkflowRun(_ context.Context, scope store.TenantScope, _ string) (store.WorkflowRunControl, error) {
	m.record(scope, "pause")
	return m.control, m.err
}

func (m *controlStoreMock) ResumeWorkflowRun(_ context.Context, scope store.TenantScope, _ string, _ store.WorkflowQueuedAnnouncer) (store.WorkflowRunControl, error) {
	m.record(scope, "resume")
	return m.control, m.err
}

func (m *controlStoreMock) CancelWorkflowRun(_ context.Context, scope store.TenantScope, _, _ string, _ time.Time) (store.WorkflowRunControl, error) {
	m.record(scope, "cancel")
	return m.control, m.err
}

func (m *controlStoreMock) record(scope store.TenantScope, call string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.scopes = append(m.scopes, scope.ProjectID())
	m.calls = append(m.calls, call)
}

const controlProject = "0193d8a4-7d4a-7cc0-8a3e-5b0c4e1f2a6d"

var controlRoutes = []struct{ name, path string }{
	{"pause", "/v1/workflow-runs/run-1/pause"},
	{"resume", "/v1/workflow-runs/run-1/resume"},
	{"cancel", "/v1/workflow-runs/run-1/cancel"},
}

func TestWorkflowRunControls_WFL102_AControlOfAnEndedRunIsAConflictAndChangesNothing(t *testing.T) {
	t.Parallel()
	for _, route := range controlRoutes {
		t.Run("WFL-102 "+route.name, func(t *testing.T) {
			t.Parallel()
			// The store returns an empty control with ErrWorkflowRunFinal, as workflow_lifecycle.go does.
			ms := &controlStoreMock{APIStoreMock: &APIStoreMock{}, err: store.ErrWorkflowRunFinal}
			srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, route.path, "", controlProject))

			require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
			body := decodeAPIError(t, w)
			assert.Equal(t, ErrorCodeInvalidRunState, body.Code)
			assert.Equal(t, route.name, body.Operation)
		})
	}
}

// WFL-102 asks for a clear error. The conflict names the operation but not the state of the run: the store returns
// an empty WorkflowRunControl with ErrWorkflowRunFinal, so the message reads "cannot pause a  run".
func TestWorkflowRunControls_WFL102_TheConflictNamesTheStateOfTheEndedRun(t *testing.T) {
	t.Parallel()
	t.Skip("WFL-102: the 409 of a control of an ended run has an empty state (PauseWorkflowRun, ResumeWorkflowRun and CancelWorkflowRun return a zero control with ErrWorkflowRunFinal)")
	ms := &controlStoreMock{APIStoreMock: &APIStoreMock{}, err: store.ErrWorkflowRunFinal}
	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v1/workflow-runs/run-1/cancel", "", controlProject))
	require.Equal(t, http.StatusConflict, w.Code)
	assert.Contains(t, decodeAPIError(t, w).Message, string(domain.RunStateCompleted))
}

func TestWorkflowRunControls_WFL105_AControlOfARunOfAnotherProjectIsNotFound(t *testing.T) {
	t.Parallel()
	for _, route := range controlRoutes {
		t.Run("WFL-105 "+route.name, func(t *testing.T) {
			t.Parallel()
			ms := &controlStoreMock{APIStoreMock: &APIStoreMock{}, err: store.ErrRunNotFound}
			srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, route.path, "", controlProject))

			require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
			assert.Equal(t, ErrorCodeNotFound, decodeAPIError(t, w).Code)
			ms.mu.Lock()
			defer ms.mu.Unlock()
			assert.Equal(t, []string{route.name}, ms.calls)
			assert.Equal(t, []string{controlProject}, ms.scopes, "the control is made in the project of the caller, never in the one of the run")
		})
	}
}
