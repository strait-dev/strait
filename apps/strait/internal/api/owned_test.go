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
	pipeline *domain.Pipeline
	run      *domain.PipelineRun
	jobRun   *domain.JobRun
	err      error
}

func (s *leakyStore) GetJobScoped(context.Context, store.TenantScope, string) (*domain.Job, error) {
	return s.job, s.err
}

func (s *leakyStore) GetPipelineScoped(context.Context, store.ProjectScope, string) (*domain.Pipeline, error) {
	return s.pipeline, s.err
}

func (s *leakyStore) GetPipelineRunScoped(context.Context, store.ProjectScope, string) (*domain.PipelineRun, error) {
	return s.run, s.err
}

func (s *leakyStore) GetRunScoped(context.Context, store.TenantScope, string) (*domain.JobRun, error) {
	return s.jobRun, s.err
}

// oneSubscription answers every read with the row it holds.
type oneSubscription struct{ sub *domain.WebhookSubscription }

func (f oneSubscription) GetWebhookSubscription(context.Context, string) (*domain.WebhookSubscription, error) {
	return f.sub, nil
}

func (f oneSubscription) GetWebhookSubscriptionScoped(context.Context, store.ProjectScope, string) (*domain.WebhookSubscription, error) {
	return f.sub, nil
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
		"ACC-187 a job of another project":                  {theirs, callerOf("proj-a", "")},
		"ACC-187 a job of another environment":              {staging, callerOf("proj-a", "env-production")},
		"ACC-187 a job of no environment, for a bound key":  {theirs, callerOf("proj-b", "env-staging")},
		"ACC-187 a read that answered nothing and no error": {nil, callerOf("proj-a", "")},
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

	t.Run("ACC-187 the caller's own job", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, job: staging}, &mockQueue{}, nil)

		job, err := srv.ownedJob(callerOf("proj-a", "env-staging"), "job-1")

		require.NoError(t, err)
		assert.Equal(t, staging, job)
	})

	t.Run("ACC-187 a failed read says nothing about the job", func(t *testing.T) {
		t.Parallel()
		broken := errors.New("connection reset")
		srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, err: broken}, &mockQueue{}, nil)

		_, err := srv.ownedJob(callerOf("proj-a", ""), "job-1")

		assertRefusal(t, err, http.StatusInternalServerError, "failed to get job")
		assert.ErrorIs(t, err, broken)
	})
}

func TestOwnedPipelineRefusesWhatTheCallerDoesNotOwn(t *testing.T) {
	t.Parallel()
	theirs := &domain.Pipeline{ID: "pipeline-1", ProjectID: "proj-b"}

	for name, row := range map[string]*domain.Pipeline{
		"ACC-188 a pipeline of another project":             theirs,
		"ACC-188 a read that answered nothing and no error": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, pipeline: row}, &mockQueue{}, nil)

			wf, err := srv.ownedPipeline(callerOf("proj-a", ""), "pipeline-1")

			assert.Nil(t, wf)
			assertRefusal(t, err, http.StatusNotFound, "pipeline not found")
		})
	}

	t.Run("ACC-188 the caller's own pipeline, whatever its environment", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, pipeline: theirs}, &mockQueue{}, nil)

		wf, err := srv.ownedPipeline(callerOf("proj-b", "env-staging"), "pipeline-1")

		require.NoError(t, err)
		assert.Equal(t, theirs, wf)
	})
}

func TestOwnedPipelineRunRefusesWhatTheCallerDoesNotOwn(t *testing.T) {
	t.Parallel()
	theirs := &domain.PipelineRun{ID: "run-1", ProjectID: "proj-b"}

	for name, row := range map[string]*domain.PipelineRun{
		"ACC-189 a pipeline run of another project":         theirs,
		"ACC-189 a read that answered nothing and no error": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, run: row}, &mockQueue{}, nil)

			for _, load := range []func(context.Context, string) (*domain.PipelineRun, error){srv.ownedPipelineRun, srv.ownedPipelineRunToAct} {
				run, err := load(callerOf("proj-a", ""), "run-1")
				assert.Nil(t, run)
				assertRefusal(t, err, http.StatusNotFound, "pipeline run not found")
			}
			// A read of its own, as the status read model is, is checked the same way.
			_, err := findPipelineRunWith(callerOf("proj-a", ""), "run-1",
				func(context.Context, string) (*domain.PipelineRun, error) { return row, nil })
			assert.ErrorIs(t, err, store.ErrPipelineRunNotFound)
		})
	}

	t.Run("ACC-189 the caller's own pipeline run", func(t *testing.T) {
		t.Parallel()
		srv := newTestServer(t, &leakyStore{APIStoreMock: &APIStoreMock{}, run: theirs}, &mockQueue{}, nil)

		run, err := srv.ownedPipelineRunToAct(callerOf("proj-b", ""), "run-1")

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
		"ACC-190 for a project key":      callerOf("proj-a", ""),
		"ACC-190 for an environment key": callerOf("proj-a", "env-staging"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run, err := leaking(t).ownedRun(caller, "run-1")

			assert.Nil(t, run)
			assertRefusal(t, err, http.StatusNotFound, "run not found")
		})
	}

	t.Run("ACC-190 an internal caller that named no project reads by id", func(t *testing.T) {
		t.Parallel()
		run, err := leaking(t).ownedRun(callerOf("", ""), "run-1")

		require.NoError(t, err)
		assert.Equal(t, theirs.ID, run.ID)
	})
}

type oneJobGroup struct{ group *domain.JobGroup }

func (f oneJobGroup) GetJobGroup(context.Context, store.ProjectScope, string) (*domain.JobGroup, error) {
	return f.group, nil
}

// projectEnvironments answers any id with an environment of the named project.
type projectEnvironments string

func (f projectEnvironments) GetEnvironment(_ context.Context, _ store.TenantScope, id string) (*domain.Environment, error) {
	return &domain.Environment{ID: id, ProjectID: string(f)}, nil
}

func TestOwnedJobGroupAndEnvironmentRefuseWhatTheCallerDoesNotOwn(t *testing.T) {
	t.Parallel()
	groups := oneJobGroup{&domain.JobGroup{ID: "group-1", ProjectID: "proj-b"}}
	environments := projectEnvironments("proj-a")
	project := testProjectScope(t, "proj-a")

	t.Run("ACC-191 a job group of another project", func(t *testing.T) {
		t.Parallel()
		group, err := ownedJobGroup(callerOf("proj-a", ""), groups, project, "group-1")

		assert.Nil(t, group)
		assertRefusal(t, err, http.StatusNotFound, "job group not found")
	})
	t.Run("ACC-192 an environment of another project or another environment", func(t *testing.T) {
		t.Parallel()
		for _, caller := range []context.Context{callerOf("proj-b", ""), callerOf("proj-a", "env-production")} {
			env, err := ownedEnvironment(caller, environments, project, "env-staging")

			assert.Nil(t, env)
			assertRefusal(t, err, http.StatusNotFound, "environment not found")
		}
		env, err := ownedEnvironment(callerOf("proj-a", "env-staging"), environments, project, "env-staging")
		require.NoError(t, err)
		assert.Equal(t, "env-staging", env.ID)
	})
}

type oneRole struct{ role *domain.ProjectRole }

func (f oneRole) GetProjectRole(context.Context, store.ProjectScope, string) (*domain.ProjectRole, error) {
	return f.role, nil
}

type oneAPIKey struct{ key *domain.APIKey }

func (f oneAPIKey) GetAPIKeyByID(context.Context, store.ProjectScope, string) (*domain.APIKey, error) {
	return f.key, nil
}

func TestOwnedRoleKeyAndSubscriptionRefuseWhatTheCallerDoesNotOwn(t *testing.T) {
	t.Parallel()
	roles := oneRole{&domain.ProjectRole{ID: "role-1", ProjectID: "proj-b"}}
	keys := oneAPIKey{&domain.APIKey{ID: "key-1", ProjectID: "proj-a", EnvironmentID: "env-staging"}}
	subscriptions := oneSubscription{&domain.WebhookSubscription{ID: "sub-1", ProjectID: "proj-b"}}
	project := testProjectScope(t, "proj-a")

	t.Run("ACC-193 a role of another project", func(t *testing.T) {
		t.Parallel()
		role, err := ownedRole(callerOf("proj-a", ""), roles, project, "role-1")

		assert.Nil(t, role)
		assertRefusal(t, err, http.StatusNotFound, "role not found")
		_, err = findRole(callerOf("proj-a", ""), roles, project, "role-1")
		assert.ErrorIs(t, err, store.ErrRoleNotFound)
	})
	t.Run("ACC-194 an API key of another project or environment", func(t *testing.T) {
		t.Parallel()
		for _, caller := range []context.Context{callerOf("proj-b", ""), callerOf("proj-a", "env-production")} {
			key, err := ownedAPIKey(caller, keys, project, "key-1")

			assert.Nil(t, key)
			assertRefusal(t, err, http.StatusNotFound, "api key not found")
		}
		key, err := ownedAPIKey(callerOf("proj-a", "env-staging"), keys, project, "key-1")
		require.NoError(t, err)
		assert.Equal(t, "key-1", key.ID)
	})
	t.Run("ACC-195 a webhook subscription of another project", func(t *testing.T) {
		t.Parallel()
		sub, err := ownedWebhookSubscription(callerOf("proj-a", ""), subscriptions, "sub-1")

		assert.Nil(t, sub)
		assertRefusal(t, err, http.StatusNotFound, "webhook subscription not found")
	})
}

func TestOwnedEventTriggerRefusesWhatTheCallerDoesNotOwn(t *testing.T) {
	t.Parallel()
	trigger := &domain.EventTrigger{ID: "evt-1", EventKey: "order", ProjectID: "proj-a", EnvironmentID: "env-staging"}
	srv := newTestServer(t, &APIStoreMock{
		ListWaitsOfKeyScopedFunc: waitsOfKey(func(context.Context, string, string) (*domain.EventTrigger, error) {
			return trigger, nil
		}),
	}, &mockQueue{}, nil)

	t.Run("ACC-196 an event trigger of another project or environment", func(t *testing.T) {
		t.Parallel()
		for _, caller := range []context.Context{callerOf("proj-b", ""), callerOf("proj-a", "env-production")} {
			got, err := srv.ownedEventTrigger(caller, "order", "", "test.project_match", "test")

			assert.Nil(t, got)
			assertRefusal(t, err, http.StatusNotFound, "event trigger not found")
		}
		got, err := srv.ownedEventTrigger(callerOf("proj-a", "env-staging"), "order", "", "test.project_match", "test")
		require.NoError(t, err)
		assert.Equal(t, trigger, got)
	})
	t.Run("ACC-196 a caller with no project that is not internal", func(t *testing.T) {
		t.Parallel()
		_, err := srv.ownedEventTrigger(callerOf("", ""), "order", "", "test.project_match", "test")

		assertRefusal(t, err, http.StatusBadRequest, "project context is required -- authenticate with an API key")
	})
}

func TestRequireNamedProjectRefusesAnotherProject(t *testing.T) {
	t.Parallel()

	t.Run("ACC-197 a body naming another project is forbidden", func(t *testing.T) {
		t.Parallel()
		assertRefusal(t, requireNamedProject(callerOf("proj-a", ""), "proj-b"), http.StatusForbidden, "project_id does not match authenticated project")
		assert.NoError(t, requireNamedProject(callerOf("proj-a", ""), "proj-a"))
		assert.NoError(t, requireNamedProject(callerOf("", ""), "proj-b"))
	})
}
