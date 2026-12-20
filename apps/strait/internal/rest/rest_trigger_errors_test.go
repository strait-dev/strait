//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestRESTInvalidTriggerMapsTo4xxWithReason(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		job        func() *domain.Job
		jobID      string
		body       string
		wantStatus int
		wantCode   string
		wantReason string
	}{
		{
			name:       "job disabled",
			job:        func() *domain.Job { j := testEnabledJob("job-1"); j.Enabled = false; return j },
			jobID:      "job-1",
			body:       `{"payload":{}}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   ErrorCodeBadRequest,
			wantReason: "disabled",
		},
		{
			name:       "job paused",
			job:        func() *domain.Job { j := testEnabledJob("job-1"); j.Paused = true; return j },
			jobID:      "job-1",
			body:       `{"payload":{}}`,
			wantStatus: http.StatusConflict,
			wantCode:   ErrorCodeConflict,
			wantReason: "paused",
		},
		{
			name:       "payload too large",
			job:        func() *domain.Job { return testEnabledJob("job-1") },
			jobID:      "job-1",
			body:       `{"payload":{"data":"` + strings.Repeat("x", 6*1024*1024) + `"}}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   ErrorCodeBadRequest,
			wantReason: "payload",
		},
		{
			name:       "empty job id",
			jobID:      "%20",
			body:       `{"payload":{}}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   ErrorCodeBadRequest,
			wantReason: "job",
		},
	}

	for _, tc := range cases {
		t.Run("REST-091 "+tc.name+" maps to "+http.StatusText(tc.wantStatus)+" with the reason", func(t *testing.T) {
			t.Parallel()
			ms := &APIStoreMock{
				GetJobFunc: func(context.Context, string) (*domain.Job, error) {
					if tc.job == nil {
						return nil, nil
					}
					return tc.job(), nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, nil)
			// Lift the body cap above the payload cap so the payload check, not the
			// body reader, is what rejects the oversized trigger.
			srv.maxRequestBodySize = 16 << 20

			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, authedProjectRequest(http.MethodPost, "/v2/jobs/"+tc.jobID+"/trigger", tc.body, "proj-1"))

			require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
			env := decodeEnvelope(t, rec)
			assert.Equal(t, tc.wantCode, env.Error.Code)
			assert.Contains(t, strings.ToLower(env.Error.Message), tc.wantReason)
		})
	}
}
