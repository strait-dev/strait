package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
	"strait/internal/store"
)

// The stored job predates the checks: its slug and its time zone would be refused today.
func definitionCheckServer(t *testing.T, writes *int) *Server {
	t.Helper()
	return newTestServer(t, &APIStoreMock{
		CreateJobFunc: func(context.Context, *domain.Job) error {
			*writes++
			return nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{
				ID: id, ProjectID: "proj-1", Name: "Old", Slug: "old/slug", Enabled: true, TimeoutSecs: 60, Version: 1,
				Timezone: "Mars/Olympus", EndpointURL: "https://example.com/hook", ExecutionMode: domain.ExecutionModeHTTP,
			}, nil
		},
		UpdateJobFunc: func(context.Context, store.TenantScope, *domain.Job) error {
			*writes++
			return nil
		},
	}, &mockQueue{}, nil)
}

func TestBUN035_JobDefinitionIsCheckedWhenItIsSaved(t *testing.T) {
	t.Parallel()

	for name, tc := range map[string]struct {
		method, path, body string
		status             int
		field              string
	}{
		"BUN-035 create with a wrong time zone": {
			http.MethodPost, "/v1/jobs/", `{"project_id":"proj-1","name":"J","slug":"j","endpoint_url":"https://example.com/hook","cron":"0 9 * * *","timezone":"Mars/Olympus"}`,
			http.StatusBadRequest, "timezone: ",
		},
		"BUN-035 create with the zone of the server": {
			http.MethodPost, "/v1/jobs/", `{"project_id":"proj-1","name":"J","slug":"j","endpoint_url":"https://example.com/hook","timezone":"Local"}`,
			http.StatusBadRequest, "timezone: ",
		},
		"BUN-035 create with a wrong cron": {
			http.MethodPost, "/v1/jobs/", `{"project_id":"proj-1","name":"J","slug":"j","endpoint_url":"https://example.com/hook","cron":"61 * * * *"}`,
			http.StatusBadRequest, "cron: ",
		},
		"BUN-035 create with a wrong payload schema": {
			http.MethodPost, "/v1/jobs/", `{"project_id":"proj-1","name":"J","slug":"j","endpoint_url":"https://example.com/hook","payload_schema":{"type":"strng"}}`,
			http.StatusBadRequest, "payload_schema: ",
		},
		"SEC-074 create with a path as the slug": {
			http.MethodPost, "/v1/jobs/", `{"project_id":"proj-1","name":"J","slug":"../x","endpoint_url":"https://example.com/hook"}`,
			http.StatusBadRequest, "slug: ",
		},
		"BUN-035 a valid job is created": {
			http.MethodPost, "/v1/jobs/", `{"project_id":"proj-1","name":"J","slug":"j","endpoint_url":"https://example.com/hook","cron":"0 9 * * *","timezone":"Europe/Paris","payload_schema":{"type":"object"}}`,
			http.StatusCreated, "",
		},
		"BUN-035 update to a wrong time zone": {
			http.MethodPatch, "/v1/jobs/job-1", `{"timezone":"Mars/Phobos"}`, http.StatusBadRequest, "timezone: ",
		},
		"BUN-035 a new schedule in a stored wrong time zone": {
			http.MethodPatch, "/v1/jobs/job-1", `{"cron":"0 9 * * *"}`, http.StatusBadRequest, "timezone: ",
		},
		"BUN-035 update to a wrong payload schema": {
			http.MethodPatch, "/v1/jobs/job-1", `{"payload_schema":[1]}`, http.StatusBadRequest, "payload_schema: ",
		},
		"SEC-074 update to a path as the slug": {
			http.MethodPatch, "/v1/jobs/job-1", `{"slug":"../x"}`, http.StatusBadRequest, "slug: ",
		},
		"SEC-074 an older job stays editable": {
			http.MethodPatch, "/v1/jobs/job-1", `{"name":"New","slug":"old/slug"}`, http.StatusOK, "",
		},
		"BUN-035 a schedule and its corrected time zone": {
			http.MethodPatch, "/v1/jobs/job-1", `{"cron":"0 9 * * *","timezone":"UTC"}`, http.StatusOK, "",
		},
		"BUN-035 clone of a job with a wrong time zone": {
			http.MethodPost, "/v1/jobs/job-1/clone", `{"name":"C","slug":"c"}`, http.StatusBadRequest, "timezone: ",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			writes := 0
			srv := definitionCheckServer(t, &writes)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(tc.method, tc.path, tc.body, "proj-1"))

			assert.Equal(t, tc.status, w.Code, w.Body.String())
			if tc.field == "" {
				assert.Equal(t, 1, writes)
				return
			}
			assert.Contains(t, w.Body.String(), tc.field)
			assert.Zero(t, writes, "a refused job is not stored")
		})
	}
}

func TestSEC074_EveryRouteThatTakesASlugRefusesAPath(t *testing.T) {
	t.Parallel()

	for name, path := range map[string]string{
		"SEC-074 pipeline":    "/v1/pipelines",
		"SEC-074 environment": "/v1/environments/",
		"SEC-074 job group":   "/v1/job-groups/",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// The mock has no write function, so a write fails the test.
			srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, path, `{"project_id":"proj-1","name":"N","slug":"../x","steps":[]}`, "proj-1"))

			assert.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())
			assert.Contains(t, w.Body.String(), "slug: ")
		})
	}
}
