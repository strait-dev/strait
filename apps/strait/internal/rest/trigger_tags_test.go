package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestHandleTriggerJob_RejectsOversizedTags_RUNS008(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{
				ID:          id,
				ProjectID:   "proj-1",
				Enabled:     true,
				TimeoutSecs: 60,
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	var body strings.Builder
	body.WriteString(`{"tags":{`)
	for i := range 21 {
		if i > 0 {
			body.WriteByte(',')
		}
		body.WriteString(`"k`)
		body.WriteByte(byte('a' + i))
		body.WriteString(`":"v"`)
	}
	body.WriteString(`}}`)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/jobs/job-1/trigger", body.String(), "proj-1"))
	require.Equal(t, http.StatusBadRequest,
		w.Code,
	)
	require.Contains(
		t, w.Body.String(), "too many tags")
}
