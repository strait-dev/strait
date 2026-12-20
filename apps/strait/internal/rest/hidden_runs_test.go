package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestHiddenRunCheckFailsClosed: when the store cannot say whether a dead letter is hidden, the run is
// not shown. A run in another state is served without the question.
func TestHiddenRunCheckFailsClosed(t *testing.T) {
	t.Parallel()

	status := domain.RunStateDeadLetter
	ms := &APIStoreMock{GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
		return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: status, Error: "the error of the run"}, nil
	}}
	asked := 0
	ms.SetHiddenRunsFunc(func([]string) ([]string, error) {
		asked++
		return nil, errors.New("database down")
	})
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	get := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/run-1", "", "proj-1"))
		return w
	}

	w := get()
	require.Equal(t, http.StatusInternalServerError, w.Code)
	assert.NotContains(t, w.Body.String(), "the error of the run")
	assert.Equal(t, 1, asked)

	status = domain.RunStateFailed
	assert.Equal(t, http.StatusOK, get().Code)
	assert.Equal(t, 1, asked, "only a dead letter is ever hidden")
}
