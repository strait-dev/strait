package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

// A policy is found by the name of the path parameter. This walks every operation below a job, a pipeline or a run
// and asks for the policies of exactly that one, so a parameter that is renamed on one side only fails here and does
// not turn the policies of the route off.
func TestREST572_PoliciesOfEveryRouteBelowAResource(t *testing.T) {
	t.Parallel()
	kinds := map[string]string{"jobs": "job", "pipelines": "pipeline", "runs": "run"}
	walked := map[string]int{}
	for _, op := range mountedTable(t).ops {
		collection, below, found := strings.Cut(strings.TrimPrefix(op.path, "/v2/"), "/{")
		kind, ok := kinds[collection]
		if !found || !ok || op.permission.guard == nil {
			continue
		}
		walked[collection]++
		name, _, _ := strings.Cut(below, "}")

		var asked []string
		ms := &APIStoreMock{
			GetUserPermissionsFunc: func(context.Context, string, string) ([]string, error) { return []string{}, nil }, // a member without permissions
			GetResourcePoliciesFunc: func(_ context.Context, _, resourceType, resourceID, _ string) ([]string, error) {
				asked = append(asked, resourceType+"/"+resourceID)
				return []string{domain.PermissionAll}, nil
			},
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) { return &domain.Job{ID: id}, nil },
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: domain.RunStateCompleted}, nil
			},
			GetPipelineFunc: func(_ context.Context, id string) (*domain.Pipeline, error) { return &domain.Pipeline{ID: id}, nil },
		}
		srv := newTestServer(t, ms, nil, nil)
		router := chi.NewRouter()
		router.With(op.permission.step(srv).Wrap).MethodFunc(op.method, op.path, func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		})
		path := pathParamPattern.ReplaceAllString(strings.Replace(op.path, "{"+name+"}", "res-1", 1), "other")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, userCtx(httptest.NewRequestWithContext(t.Context(), op.method, path, nil), "proj-1", "person-1"))
		assert.Equal(t, http.StatusNoContent, w.Code, "%s refuses a person with a policy on the %s", op.name(), kind)
		assert.Contains(t, asked, kind+"/res-1", op.name())
	}
	for _, collection := range []string{"jobs", "pipelines", "runs"} {
		assert.NotZero(t, walked[collection], collection)
	}
}
