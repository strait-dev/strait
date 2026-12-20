package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/store"
)

// A reschedule sets the start time and may replace the payload, so it is held to what a trigger is.
func TestHandleRescheduleRun_ChecksWhatATriggerChecks(t *testing.T) {
	t.Parallel()

	in := func(d time.Duration) string { return time.Now().Add(d).UTC().Format(time.RFC3339) }
	for name, body := range map[string]string{
		"a payload that breaks the schema of the job": `{"scheduled_at":"` + in(time.Hour) + `","payload":{"order":"not a number"}}`,
		"a start more than 30 days away":              `{"scheduled_at":"` + in(400*24*time.Hour) + `"}`,
		"a start in the past":                         `{"scheduled_at":"` + in(-time.Hour) + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			written := false
			ms := &APIStoreMock{
				GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
					return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateScheduled, Attempt: 1}, nil
				},
				GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
					return &domain.Job{
						ID: id, ProjectID: "proj-1", Enabled: true,
						PayloadSchema: json.RawMessage(`{"type":"object","properties":{"order":{"type":"integer"}}}`),
					}, nil
				},
				RescheduleRunFunc: func(context.Context, store.TenantScope, string, time.Time, json.RawMessage) error {
					written = true
					return nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, nil)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, authedProjectRequest(http.MethodPost, "/v2/runs/run-1/reschedule", body, "proj-1"))
			assert.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
			assert.False(t, written, "the run was rescheduled")
		})
	}
}
