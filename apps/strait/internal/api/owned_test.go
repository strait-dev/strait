package api

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// leakyStore hands every scoped read by id whatever row it holds, as a statement
// that had lost its scope would. A loader still has to refuse it.
type leakyStore struct {
	*APIStoreMock

	job      *domain.Job
	workflow *domain.Workflow
	err      error
}

func (s *leakyStore) GetJobScoped(context.Context, store.TenantScope, string) (*domain.Job, error) {
	return s.job, s.err
}

func (s *leakyStore) GetWorkflowScoped(context.Context, store.ProjectScope, string) (*domain.Workflow, error) {
	return s.workflow, s.err
}

// callerOf is the context of a request of projectID, bound to environmentID when
// that is not empty.
func callerOf(projectID, environmentID string) context.Context {
	ctx := context.Background()
	if projectID != "" {
		ctx = context.WithValue(ctx, ctxProjectIDKey, projectID)
	}
	if environmentID != "" {
		ctx = context.WithValue(ctx, ctxEnvironmentIDKey, environmentID)
	}
	return ctx
}

// assertRefusal checks that err answers a request with status and message.
func assertRefusal(t *testing.T, err error, status int, message string) {
	t.Helper()
	var statusErr huma.StatusError
	require.ErrorAs(t, err, &statusErr)
	assert.Equal(t, status, statusErr.GetStatus())
	assert.Equal(t, message, statusErr.Error())
}

func TestOwnedJobRefusesWhatTheCallerDoesNotOwn(t *testing.T) {
	t.Parallel()
	theirs := &domain.Job{ID: "job-1", ProjectID: "proj-b"}
	staging := &domain.Job{ID: "job-1", ProjectID: "proj-a", EnvironmentID: "env-staging"}

	for name, tc := range map[string]struct {
		row    *domain.Job
		caller context.Context //nolint:containedctx // Each case carries the caller it runs as.
	}{
		"API-OWN-004 a job of another project":                  {theirs, callerOf("proj-a", "")},
		"API-OWN-004 a job of another environment":              {staging, callerOf("proj-a", "env-production")},
		"API-OWN-004 a job of no environment, for a bound key":  {theirs, callerOf("proj-b", "env-staging")},
		"API-OWN-004 a read that answered nothing and no error": {nil, callerOf("proj-a", "")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, job: tc.row}, &mockQueue{}, nil)

			job, err := srv.ownedJob(tc.caller, "job-1")

			assert.Nil(t, job)
			assertRefusal(t, err, http.StatusNotFound, "job not found")
			_, err = srv.findJob(tc.caller, "job-1")
			assert.ErrorIs(t, err, store.ErrJobNotFound)
		})
	}

	t.Run("API-OWN-004 the caller's own job", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, job: staging}, &mockQueue{}, nil)

		job, err := srv.ownedJob(callerOf("proj-a", "env-staging"), "job-1")

		require.NoError(t, err)
		assert.Equal(t, staging, job)
	})

	t.Run("API-OWN-004 a failed read says nothing about the job", func(t *testing.T) {
		t.Parallel()
		broken := errors.New("connection reset")
		srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, err: broken}, &mockQueue{}, nil)

		_, err := srv.ownedJob(callerOf("proj-a", ""), "job-1")

		assertRefusal(t, err, http.StatusInternalServerError, "failed to get job")
		assert.ErrorIs(t, err, broken)
	})
}

func TestOwnedWorkflowRefusesWhatTheCallerDoesNotOwn(t *testing.T) {
	t.Parallel()
	theirs := &domain.Workflow{ID: "workflow-1", ProjectID: "proj-b"}

	for name, row := range map[string]*domain.Workflow{
		"API-OWN-005 a workflow of another project":             theirs,
		"API-OWN-005 a read that answered nothing and no error": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, workflow: row}, &mockQueue{}, nil)

			wf, err := srv.ownedWorkflow(callerOf("proj-a", ""), "workflow-1")

			assert.Nil(t, wf)
			assertRefusal(t, err, http.StatusNotFound, "workflow not found")
		})
	}

	t.Run("API-OWN-005 the caller's own workflow, whatever its environment", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, workflow: theirs}, &mockQueue{}, nil)

		wf, err := srv.ownedWorkflow(callerOf("proj-b", "env-staging"), "workflow-1")

		require.NoError(t, err)
		assert.Equal(t, theirs, wf)
	})
}
