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
	run      *domain.WorkflowRun
	jobRun   *domain.JobRun
	sub      *domain.WebhookSubscription
	err      error
}

func (s *leakyStore) GetJobScoped(context.Context, store.TenantScope, string) (*domain.Job, error) {
	return s.job, s.err
}

func (s *leakyStore) GetWorkflowScoped(context.Context, store.ProjectScope, string) (*domain.Workflow, error) {
	return s.workflow, s.err
}

func (s *leakyStore) GetWorkflowRunScoped(context.Context, store.ProjectScope, string) (*domain.WorkflowRun, error) {
	return s.run, s.err
}

func (s *leakyStore) GetRunScoped(context.Context, store.TenantScope, string) (*domain.JobRun, error) {
	return s.jobRun, s.err
}

func (s *leakyStore) GetWebhookSubscriptionScoped(context.Context, store.ProjectScope, string) (*domain.WebhookSubscription, error) {
	return s.sub, s.err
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

func TestOwnedWorkflowRunRefusesWhatTheCallerDoesNotOwn(t *testing.T) {
	t.Parallel()
	theirs := &domain.WorkflowRun{ID: "run-1", ProjectID: "proj-b"}

	for name, row := range map[string]*domain.WorkflowRun{
		"API-OWN-006 a workflow run of another project":         theirs,
		"API-OWN-006 a read that answered nothing and no error": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, run: row}, &mockQueue{}, nil)

			for _, load := range []func(context.Context, string) (*domain.WorkflowRun, error){srv.ownedWorkflowRun, srv.ownedWorkflowRunToAct} {
				run, err := load(callerOf("proj-a", ""), "run-1")
				assert.Nil(t, run)
				assertRefusal(t, err, http.StatusNotFound, "workflow run not found")
			}
			// A read of its own, as the status read model is, is checked the same way.
			_, err := findWorkflowRunWith(callerOf("proj-a", ""), "run-1",
				func(context.Context, string) (*domain.WorkflowRun, error) { return row, nil })
			assert.ErrorIs(t, err, store.ErrWorkflowRunNotFound)
		})
	}

	t.Run("API-OWN-006 the caller's own workflow run", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, run: theirs}, &mockQueue{}, nil)

		run, err := srv.ownedWorkflowRunToAct(callerOf("proj-b", ""), "run-1")

		require.NoError(t, err)
		assert.Equal(t, theirs, run)
	})
}

func TestOwnedRunRefusesAnotherProjectsRun(t *testing.T) {
	t.Parallel()
	theirs := &domain.JobRun{ID: "run-1", ProjectID: "proj-b"}
	leaking := func(t *testing.T) *Server {
		t.Helper()
		return newTestServer(t, &leakyStore{
			APIStoreMock: &APIStoreMock{GetRunFunc: func(context.Context, string) (*domain.JobRun, error) { return theirs, nil }},
			jobRun:       theirs,
		}, &mockQueue{}, nil)
	}

	// A project key reads through the status read model, an environment key
	// through the scoped statement. Both answers are checked.
	for name, caller := range map[string]context.Context{
		"API-OWN-007 for a project key":      callerOf("proj-a", ""),
		"API-OWN-007 for an environment key": callerOf("proj-a", "env-staging"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run, err := leaking(t).ownedRun(caller, "run-1")

			assert.Nil(t, run)
			assertRefusal(t, err, http.StatusNotFound, "run not found")
		})
	}

	t.Run("API-OWN-007 an internal caller that named no project reads by id", func(t *testing.T) {
		t.Parallel()
		run, err := leaking(t).ownedRun(callerOf("", ""), "run-1")

		require.NoError(t, err)
		assert.Equal(t, theirs.ID, run.ID)
	})
}

func TestOwnedJobGroupAndEnvironmentRefuseWhatTheCallerDoesNotOwn(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{
		GetJobGroupFunc: func(context.Context, store.ProjectScope, string) (*domain.JobGroup, error) {
			return &domain.JobGroup{ID: "group-1", ProjectID: "proj-b"}, nil
		},
		GetEnvironmentFunc: func(_ context.Context, _ store.TenantScope, id string) (*domain.Environment, error) {
			return &domain.Environment{ID: id, ProjectID: "proj-a"}, nil
		},
	}, &mockQueue{}, nil)
	project := testProjectScope(t, "proj-a")

	t.Run("API-OWN-008 a job group of another project", func(t *testing.T) {
		t.Parallel()
		group, err := srv.ownedJobGroup(callerOf("proj-a", ""), project, "group-1")

		assert.Nil(t, group)
		assertRefusal(t, err, http.StatusNotFound, "job group not found")
	})
	t.Run("API-OWN-009 an environment of another project or another environment", func(t *testing.T) {
		t.Parallel()
		for _, caller := range []context.Context{callerOf("proj-b", ""), callerOf("proj-a", "env-production")} {
			env, err := srv.ownedEnvironment(caller, project, "env-staging")

			assert.Nil(t, env)
			assertRefusal(t, err, http.StatusNotFound, "environment not found")
		}
		env, err := srv.ownedEnvironment(callerOf("proj-a", "env-staging"), project, "env-staging")
		require.NoError(t, err)
		assert.Equal(t, "env-staging", env.ID)
	})
}

func TestOwnedRoleKeyAndSubscriptionRefuseWhatTheCallerDoesNotOwn(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &leakyStore{
		APIStoreMock: &APIStoreMock{
			GetProjectRoleFunc: func(context.Context, store.ProjectScope, string) (*domain.ProjectRole, error) {
				return &domain.ProjectRole{ID: "role-1", ProjectID: "proj-b"}, nil
			},
			GetAPIKeyByIDFunc: func(context.Context, store.ProjectScope, string) (*domain.APIKey, error) {
				return &domain.APIKey{ID: "key-1", ProjectID: "proj-a", EnvironmentID: "env-staging"}, nil
			},
		},
		sub: &domain.WebhookSubscription{ID: "sub-1", ProjectID: "proj-b"},
	}, &mockQueue{}, nil)
	project := testProjectScope(t, "proj-a")

	t.Run("API-OWN-010 a role of another project", func(t *testing.T) {
		t.Parallel()
		role, err := srv.ownedRole(callerOf("proj-a", ""), project, "role-1")

		assert.Nil(t, role)
		assertRefusal(t, err, http.StatusNotFound, "role not found")
		_, err = srv.findRole(callerOf("proj-a", ""), project, "role-1")
		assert.ErrorIs(t, err, store.ErrRoleNotFound)
	})
	t.Run("API-OWN-011 an API key of another project or environment", func(t *testing.T) {
		t.Parallel()
		for _, caller := range []context.Context{callerOf("proj-b", ""), callerOf("proj-a", "env-production")} {
			key, err := srv.ownedAPIKey(caller, project, "key-1")

			assert.Nil(t, key)
			assertRefusal(t, err, http.StatusNotFound, "api key not found")
		}
		key, err := srv.ownedAPIKey(callerOf("proj-a", "env-staging"), project, "key-1")
		require.NoError(t, err)
		assert.Equal(t, "key-1", key.ID)
	})
	t.Run("API-OWN-012 a webhook subscription of another project", func(t *testing.T) {
		t.Parallel()
		sub, err := srv.ownedWebhookSubscription(callerOf("proj-a", ""), "sub-1")

		assert.Nil(t, sub)
		assertRefusal(t, err, http.StatusNotFound, "webhook subscription not found")
	})
}

func TestOwnedEventTriggerRefusesWhatTheCallerDoesNotOwn(t *testing.T) {
	t.Parallel()
	trigger := &domain.EventTrigger{ID: "evt-1", EventKey: "order", ProjectID: "proj-a", EnvironmentID: "env-staging"}
	srv := newTestServer(t, &APIStoreMock{
		GetEventTriggerByEventKeyForProjectFunc: func(context.Context, string, string) (*domain.EventTrigger, error) {
			return trigger, nil
		},
	}, &mockQueue{}, nil)

	t.Run("API-OWN-013 an event trigger of another project or environment", func(t *testing.T) {
		t.Parallel()
		for _, caller := range []context.Context{callerOf("proj-b", ""), callerOf("proj-a", "env-production")} {
			got, err := srv.ownedEventTrigger(caller, "order", "test.project_match", "test")

			assert.Nil(t, got)
			assertRefusal(t, err, http.StatusNotFound, "event trigger not found")
		}
		got, err := srv.ownedEventTrigger(callerOf("proj-a", "env-staging"), "order", "test.project_match", "test")
		require.NoError(t, err)
		assert.Equal(t, trigger, got)
	})
	t.Run("API-OWN-013 a caller with no project that is not internal", func(t *testing.T) {
		t.Parallel()
		_, err := srv.ownedEventTrigger(callerOf("", ""), "order", "test.project_match", "test")

		assertRefusal(t, err, http.StatusBadRequest, "project context is required -- authenticate with an API key")
	})
}

func TestRequireNamedProjectRefusesAnotherProject(t *testing.T) {
	t.Parallel()

	t.Run("API-OWN-014 a body naming another project is forbidden", func(t *testing.T) {
		t.Parallel()
		assertRefusal(t, requireNamedProject(callerOf("proj-a", ""), "proj-b"), http.StatusForbidden, "project_id does not match authenticated project")
		assert.NoError(t, requireNamedProject(callerOf("proj-a", ""), "proj-a"))
		assert.NoError(t, requireNamedProject(callerOf("", ""), "proj-b"))
	})
}
