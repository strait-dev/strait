//go:build integration

package projects_test

import (
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
)

func TestArchiveEnvironment(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	project, scope := f.createProject(t, "org-archive", "Archive")
	environmentID := f.environmentID(t, project.ID, "staging")

	t.Run("PROJ-037 archiving pauses jobs, keeps secrets, and can be undone", func(t *testing.T) {
		scheduled := f.createJob(t, project.ID, environmentID, "0 9 * * *")
		paused := f.createJob(t, project.ID, environmentID, "")
		_, err := f.db.Pool.Exec(ctx,
			`UPDATE jobs SET paused = TRUE, paused_at = NOW(), pause_reason = 'by hand' WHERE id = $1`, paused.ID)
		require.NoError(t, err)
		secret := &domain.JobSecret{
			SecretKey: "API_KEY", Environment: environmentID, JobID: scheduled.ID,
			Value: domain.NewSecretValue([]byte("value")),
		}
		require.NoError(t, f.svc.CreateSecret(ctx, scope, secret))

		archived, err := f.svc.ArchiveEnvironment(ctx, scope, environmentID)
		require.NoError(t, err)
		require.NotNil(t, archived.ArchivedAt)

		job, err := f.q.GetJob(ctx, scheduled.ID)
		require.NoError(t, err)
		assert.True(t, job.EnvironmentArchived(), "a new run of the job must be refused")
		cron, err := f.q.ListCronJobs(ctx, store.NewSystemScope("test"))
		require.NoError(t, err)
		assert.Empty(t, cron, "the schedules of an archived environment do not fire")
		_, err = f.svc.Secret(ctx, scope, secret.ID)
		require.NoError(t, err)

		_, err = f.db.Pool.Exec(ctx, `UPDATE jobs SET paused = FALSE, pause_reason = NULL WHERE id = $1`, scheduled.ID)
		require.NoError(t, err)
		job, err = f.q.GetJob(ctx, scheduled.ID)
		require.NoError(t, err)
		assert.True(t, job.EnvironmentArchived(), "a job of an archived environment cannot be resumed")

		restored, err := f.svc.UnarchiveEnvironment(ctx, scope, environmentID)
		require.NoError(t, err)
		assert.Nil(t, restored.ArchivedAt)
		job, err = f.q.GetJob(ctx, scheduled.ID)
		require.NoError(t, err)
		assert.False(t, job.Paused)
		job, err = f.q.GetJob(ctx, paused.ID)
		require.NoError(t, err)
		assert.True(t, job.Paused, "a job paused for another reason stays paused")
	})
}

func TestEnvironmentInheritance(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	_, scope := f.createProject(t, "org-inherit", "Child")
	other, otherScope := f.createProject(t, "org-inherit", "Other")

	create := func(t *testing.T, slug, parentID string, variables map[string]string) *domain.Environment {
		t.Helper()
		env := &domain.Environment{Name: slug, Slug: slug, ParentID: parentID, Variables: variables}
		require.NoError(t, f.svc.CreateEnvironment(ctx, scope, env))
		return env
	}

	t.Run("DB-018 inheritance never crosses projects", func(t *testing.T) {
		foreign := f.environmentID(t, other.ID, "production")
		production, err := f.svc.Environment(ctx, otherScope, foreign)
		require.NoError(t, err)
		production.Variables = map[string]string{"FOREIGN": "value"}
		require.NoError(t, f.svc.UpdateEnvironment(ctx, otherScope, production))

		err = f.svc.CreateEnvironment(ctx, scope, &domain.Environment{Name: "thief", Slug: "thief", ParentID: foreign})
		require.ErrorIs(t, err, projects.ErrEnvironmentNotFound)

		child := create(t, "own", "", nil)
		err = f.svc.UpdateEnvironment(ctx, scope, &domain.Environment{ID: child.ID, Name: "own", Slug: "own", ParentID: foreign})
		require.ErrorIs(t, err, projects.ErrEnvironmentNotFound)
		_, err = f.db.Pool.Exec(ctx, `UPDATE environments SET parent_environment_id = $2 WHERE id = $1`, child.ID, foreign)
		require.Error(t, err, "the foreign key refuses a parent of another project")
		values, err := f.svc.OpenVariables(ctx, scope, child.ID)
		require.NoError(t, err)
		assert.NotContains(t, values, "FOREIGN")
	})

	t.Run("a child's variable replaces its parent's and is stored sealed", func(t *testing.T) {
		parent := create(t, "base", "", map[string]string{"URL": "https://base.example", "SHARED": "inherited"})
		child := create(t, "leaf", parent.ID, map[string]string{"URL": "https://leaf.example"})

		values, err := f.svc.OpenVariables(ctx, scope, child.ID)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"URL": "https://leaf.example", "SHARED": "inherited"}, values)
		names, err := f.svc.VariableNames(ctx, scope, child.ID)
		require.NoError(t, err)
		assert.Equal(t, []string{"SHARED", "URL"}, names)
		assert.Zero(t, f.count(t, `SELECT COUNT(*) FROM secrets WHERE position('inherited'::bytea IN value_sealed) > 0`))

		assert.ErrorIs(t, f.svc.DeleteEnvironment(ctx, scope, parent.ID), projects.ErrEnvironmentInUse)
	})

	t.Run("PROJ-074 environment failures are typed", func(t *testing.T) {
		missing := uuid.Must(uuid.NewV7()).String()
		_, err := f.svc.Environment(ctx, scope, missing)
		require.ErrorIs(t, err, projects.ErrEnvironmentNotFound)

		first := create(t, "cycle-a", "", nil)
		second := create(t, "cycle-b", first.ID, nil)
		err = f.svc.UpdateEnvironment(ctx, scope, &domain.Environment{ID: first.ID, Name: first.Name, Slug: first.Slug, ParentID: second.ID})
		require.ErrorIs(t, err, projects.ErrParentCycle)

		err = f.svc.CreateEnvironment(ctx, scope, &domain.Environment{Name: "dup", Slug: "cycle-a"})
		require.ErrorIs(t, err, projects.ErrSlugTaken)

		parentID := ""
		var depthErr error
		for i := range 11 {
			env := &domain.Environment{Name: fmt.Sprintf("deep-%d", i), Slug: fmt.Sprintf("deep-%d", i), ParentID: parentID}
			if depthErr = f.svc.CreateEnvironment(ctx, scope, env); depthErr != nil {
				break
			}
			parentID = env.ID
		}
		require.ErrorIs(t, depthErr, projects.ErrParentDepthExceeded)

		standard := f.environmentID(t, scope.ProjectID(), "production")
		require.ErrorIs(t, f.svc.DeleteEnvironment(ctx, scope, standard), projects.ErrStandardEnvironmentProtected)

		used := create(t, "used", "", nil)
		f.createJob(t, scope.ProjectID(), used.ID, "")
		assert.ErrorIs(t, f.svc.DeleteEnvironment(ctx, scope, used.ID), projects.ErrEnvironmentInUse)
	})
}
