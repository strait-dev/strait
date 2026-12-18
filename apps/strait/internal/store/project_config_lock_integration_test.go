//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// Every write of what a bundle holds waits for an apply, which has the project's configuration to itself.
func TestProjectConfigLockHoldsEveryWriter_BUN053(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: testutil.ID("project-config-lock"), OrgID: testutil.ID("org-config-lock"), Name: "config lock"}))
	projectID := testutil.ID("project-config-lock")
	scope := scopedProject(projectID)

	newJob := func() *domain.Job {
		job := baseJob(newID(), projectID)
		job.Cron = ""
		return job
	}
	stored := func() *domain.Job {
		job := newJob()
		require.NoError(t, q.CreateJob(ctx, job))
		return job
	}
	group := func() *domain.JobGroup {
		g := &domain.JobGroup{ProjectID: projectID, Name: "group", Slug: "group-" + newID()}
		require.NoError(t, q.CreateJobGroup(ctx, scope, g))
		return g
	}
	environment := func() *domain.Environment {
		e := &domain.Environment{ProjectID: projectID, Name: "environment", Slug: "environment-" + newID()}
		require.NoError(t, q.CreateEnvironment(ctx, scope, e))
		return e
	}
	pipeline := func() *domain.Pipeline {
		return testutil.MustCreatePipeline(t, ctx, q, &testutil.PipelineOpts{ProjectID: new(projectID)})
	}
	updated, enabled, deleted, endpoint := stored(), stored(), stored(), stored()
	changedGroup, deletedGroup := group(), group()
	changedEnvironment, deletedEnvironment := environment(), environment()
	published, removed := pipeline(), pipeline()
	deployment := newDeployment(projectID, "production", "node")
	require.NoError(t, q.CreateDeploymentVersion(ctx, deployment))
	_, err := q.FinalizeDeploymentVersionScoped(ctx, scope, deployment.ID, "", "tester")
	require.NoError(t, err)
	secret := &domain.JobSecret{ProjectID: projectID, Environment: changedEnvironment.Slug, SecretKey: "KEPT", Value: domain.NewSecretValue([]byte("value"))}
	require.NoError(t, q.CreateJobSecret(ctx, scope, secret))

	lockForEdit := func(row store.EditedRow, id string) func(context.Context) error {
		return func(ctx context.Context) error {
			return q.RunInTx(ctx, func(ctx context.Context, tx *store.Queries) error { return tx.LockForEdit(ctx, scope, row, id) })
		}
	}

	writers := []struct {
		name  string
		write func(ctx context.Context) error
	}{
		{"try an edit of a job again", lockForEdit(store.EditedJob, newID())},
		{"try an edit of a pipeline again", lockForEdit(store.EditedPipeline, newID())},
		{"try an edit of an environment again", lockForEdit(store.EditedEnvironment, newID())},
		{"try an edit of a job group again", lockForEdit(store.EditedJobGroup, newID())},
		{"create a job", func(ctx context.Context) error { return q.CreateJob(ctx, newJob()) }},
		{"create a job within the limit", func(ctx context.Context) error { return q.CreateJobWithinLimit(ctx, newJob()) }},
		{"update a job", func(ctx context.Context) error { return q.UpdateJob(ctx, scope, updated) }},
		{"enable jobs in a batch", func(ctx context.Context) error {
			_, err := q.BatchUpdateJobsEnabled(ctx, scope, []string{enabled.ID}, false)
			return err
		}},
		{"update the endpoint of a job", func(ctx context.Context) error {
			return q.UpdateJobEndpoint(ctx, scope, endpoint.ID, "https://example.com/new", "", "secret")
		}},
		{"delete a job", func(ctx context.Context) error { return q.DeleteJob(ctx, scope, deleted.ID) }},
		{"create a job group", func(ctx context.Context) error {
			return q.CreateJobGroup(ctx, scope, &domain.JobGroup{ProjectID: projectID, Name: "new", Slug: "new-group"})
		}},
		{"update a job group", func(ctx context.Context) error { return q.UpdateJobGroup(ctx, scope, changedGroup) }},
		{"delete a job group", func(ctx context.Context) error { return q.DeleteJobGroup(ctx, scope, deletedGroup.ID) }},
		{"create an environment", func(ctx context.Context) error {
			return q.CreateEnvironment(ctx, scope, &domain.Environment{ProjectID: projectID, Name: "new", Slug: "new-environment"})
		}},
		{"update an environment", func(ctx context.Context) error { return q.UpdateEnvironment(ctx, scope, changedEnvironment) }},
		{"delete an environment", func(ctx context.Context) error { return q.DeleteEnvironment(ctx, scope, deletedEnvironment.ID) }},
		{"create an environment secret", func(ctx context.Context) error {
			return q.CreateJobSecret(ctx, scope, &domain.JobSecret{ProjectID: projectID, Environment: changedEnvironment.Slug, SecretKey: "NEW", Value: domain.NewSecretValue([]byte("value"))})
		}},
		{"delete an environment secret", func(ctx context.Context) error { return q.DeleteJobSecret(ctx, scope, secret.ID) }},
		{"create a pipeline", func(ctx context.Context) error {
			return q.CreatePipeline(ctx, &domain.Pipeline{ProjectID: projectID, Name: "new", Slug: "new-pipeline", Enabled: true})
		}},
		{"publish a pipeline", func(ctx context.Context) error { return q.PublishPipeline(ctx, published, nil) }},
		{"delete a pipeline", func(ctx context.Context) error { return q.DeletePipeline(ctx, removed.ID) }},
		{"promote a deployment", func(ctx context.Context) error {
			_, err := q.PromoteDeploymentVersionScoped(ctx, scope, deployment.ID, "production", "tester")
			return err
		}},
		{"lower the organization to a limit", func(ctx context.Context) error {
			_, err := q.DeactivateExcessCronJobs(ctx, testutil.ID("org-config-lock"), 100)
			return err
		}},
		{"delete the project", func(ctx context.Context) error { return q.DeleteProject(ctx, scope) }},
	}

	require.NoError(t, q.RunInTx(ctx, func(txCtx context.Context, tx *store.Queries) error {
		require.NoError(t, tx.LockProjectConfig(txCtx, scope))
		for _, writer := range writers {
			t.Run("waits: "+writer.name, func(t *testing.T) {
				short, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
				defer cancel()
				require.ErrorIs(t, writer.write(short), context.DeadlineExceeded)
			})
		}
		t.Run("another project does not wait", func(t *testing.T) {
			require.NoError(t, q.CreateJob(ctx, baseJob(newID(), testutil.ID("project-config-other"))))
		})
		return nil
	}))
	for _, writer := range writers {
		t.Run("goes on: "+writer.name, func(t *testing.T) { require.NoError(t, writer.write(ctx)) })
	}
}

func TestProjectConfigLock_BUN053(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	projectID := testutil.ID("project-config-turns")
	scope := scopedProject(projectID)
	job := baseJob(newID(), projectID)
	require.NoError(t, q.CreateJob(ctx, job))

	t.Run("an apply waits for a single write and reads what it wrote", func(t *testing.T) {
		wrote, commit := make(chan struct{}), make(chan struct{})
		group := tasks.New(t)
		group.Go(func() {
			assert.NoError(t, q.RunInTx(ctx, func(ctx context.Context, tx *store.Queries) error {
				changed := *job
				changed.Name = "changed by the single route"
				err := tx.UpdateJob(ctx, scope, &changed)
				close(wrote)
				<-commit
				return err
			}))
		})
		<-wrote
		short, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		err := q.RunInTx(short, func(ctx context.Context, tx *store.Queries) error { return tx.LockProjectConfig(ctx, scope) })
		require.ErrorIs(t, err, context.DeadlineExceeded)

		group.Go(func() {
			time.Sleep(50 * time.Millisecond)
			close(commit)
		})
		require.NoError(t, q.RunInTx(ctx, func(ctx context.Context, tx *store.Queries) error {
			if err := tx.LockProjectConfig(ctx, scope); err != nil {
				return err
			}
			got, err := tx.GetJob(ctx, job.ID)
			if err != nil {
				return err
			}
			assert.Equal(t, "changed by the single route", got.Name)
			return nil
		}))
		group.Wait()
	})

	t.Run("two single writes do not wait for each other", func(t *testing.T) {
		require.NoError(t, q.RunInTx(ctx, func(txCtx context.Context, tx *store.Queries) error {
			require.NoError(t, tx.CreateJob(txCtx, baseJob(newID(), projectID)))
			short, cancel := context.WithTimeout(ctx, 2*time.Second)
			defer cancel()
			return q.CreateJob(short, baseJob(newID(), projectID))
		}))
	})

	t.Run("a transaction that shares the lock cannot take it alone", func(t *testing.T) {
		err := q.RunInTx(ctx, func(ctx context.Context, tx *store.Queries) error {
			require.NoError(t, tx.CreateJob(ctx, baseJob(newID(), projectID)))
			return tx.LockProjectConfig(ctx, scope)
		})
		require.ErrorContains(t, err, "already shares the lock")
	})

	t.Run("the lock of a savepoint that rolled back is taken again", func(t *testing.T) {
		require.NoError(t, q.RunInTx(ctx, func(txCtx context.Context, tx *store.Queries) error {
			undo := errors.New("undo")
			require.ErrorIs(t, tx.RunInTx(txCtx, func(ctx context.Context, sp *store.Queries) error {
				require.NoError(t, sp.CreateJob(ctx, baseJob(newID(), projectID)))
				return undo
			}), undo)
			require.NoError(t, tx.CreateJob(txCtx, baseJob(newID(), projectID)))

			short, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
			defer cancel()
			err := q.RunInTx(short, func(ctx context.Context, other *store.Queries) error { return other.LockProjectConfig(ctx, scope) })
			require.ErrorIs(t, err, context.DeadlineExceeded)
			return nil
		}))
	})

	t.Run("without a transaction there is nothing to hold it", func(t *testing.T) {
		require.ErrorContains(t, q.LockProjectConfig(ctx, scope), "needs an open transaction")
		require.NoError(t, q.ShareProjectConfig(ctx, scope))
	})
}
