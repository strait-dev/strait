//go:build integration

package projects_test

import (
	"context"
	"errors"
	"testing"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// serviceFixture is a Service over a real database, with the key provider the
// store seals under.
type serviceFixture struct {
	db          *testutil.TestDB
	q           *store.Queries
	svc         projects.Service
	connections projects.Connections
}

func newServiceFixture(t *testing.T) serviceFixture {
	t.Helper()
	db, err := testutil.SetupSharedTestDB(t.Context(), "../../migrations", "projects-service")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })

	keys, err := crypto.NewLocalKeyProvider(crypto.NewSecretString("0123456789abcdef0123456789abcdef"))
	require.NoError(t, err)
	q := storeSealingWith(db, keys)
	return serviceFixture{db: db, q: q, svc: projects.NewService(q), connections: projects.NewConnections(q)}
}

func storeSealingWith(db *testutil.TestDB, keys crypto.KeyProvider) *store.Queries {
	q := store.New(db.Pool)
	q.SetSealer(projects.NewStoreSealer(projects.NewSealer(keys)))
	return q
}

// createProject makes a project in orgID and returns it with its scope.
func (f serviceFixture) createProject(t *testing.T, orgID, name string) (*domain.Project, store.ProjectScope) {
	t.Helper()
	project := &domain.Project{OrgID: orgID, Name: name}
	_, err := f.svc.CreateProject(t.Context(), project, nil)
	require.NoError(t, err)
	scope, err := store.NewProjectScope(project.ID)
	require.NoError(t, err)
	return project, scope
}

// environmentID returns the id of a project's environment by slug.
func (f serviceFixture) environmentID(t *testing.T, projectID, slug string) string {
	t.Helper()
	var id string
	require.NoError(t, f.db.Pool.QueryRow(t.Context(),
		`SELECT id::text FROM environments WHERE project_id = $1 AND slug = $2`, projectID, slug).Scan(&id))
	return id
}

func (f serviceFixture) createJob(t *testing.T, projectID, environmentID, cron string) *domain.Job {
	t.Helper()
	job := testutil.BuildJob(&testutil.JobOpts{ProjectID: &projectID, Cron: &cron})
	job.EnvironmentID = environmentID
	require.NoError(t, f.q.CreateJob(t.Context(), job))
	return job
}

func (f serviceFixture) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, f.db.Pool.QueryRow(t.Context(), query, args...).Scan(&n))
	return n
}

// topics lists the domain event topics a project published, oldest first.
// Cache invalidation events are not domain events and are left out.
func (f serviceFixture) topics(t *testing.T, projectID string) []string {
	t.Helper()
	rows, err := f.db.Pool.Query(t.Context(), `
		SELECT topic FROM event_outbox
		WHERE project_id = $1 AND aggregate_type IN ('project', 'environment', 'secret', 'connection', 'member')
		ORDER BY seq`, projectID)
	require.NoError(t, err)
	defer rows.Close()
	var topics []string
	for rows.Next() {
		var topic string
		require.NoError(t, rows.Scan(&topic))
		topics = append(topics, topic)
	}
	require.NoError(t, rows.Err())
	return topics
}

// payloads returns every outbox payload of a project as one string.
func (f serviceFixture) payloads(t *testing.T, projectID string) string {
	t.Helper()
	var text string
	require.NoError(t, f.db.Pool.QueryRow(t.Context(),
		`SELECT COALESCE(string_agg(payload::text, ' '), '') FROM event_outbox WHERE project_id = $1`,
		projectID).Scan(&text))
	return text
}

func TestCreateProject(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()

	t.Run("PROJ-001 a project is created with its environments and event", func(t *testing.T) {
		project, scope := f.createProject(t, "org-create", "Acme Billing")

		stored, err := f.svc.Project(ctx, scope)
		require.NoError(t, err)
		assert.Equal(t, "org-create", stored.OrgID)
		assert.Equal(t, "acme-billing", stored.Slug)
		_, err = uuid.Parse(project.ID)
		require.NoError(t, err)

		environments, err := f.svc.ListEnvironments(ctx, scope, 10, nil)
		require.NoError(t, err)
		slugs := make([]string, 0, len(environments))
		for _, env := range environments {
			assert.True(t, env.IsStandard, env.Slug)
			slugs = append(slugs, env.Slug)
		}
		assert.ElementsMatch(t, domain.StandardEnvironmentSlugs, slugs)

		assert.Contains(t, f.topics(t, project.ID), "project.created")
		var orgID, slug string
		require.NoError(t, f.db.Pool.QueryRow(ctx,
			`SELECT payload->>'org_id', payload->>'slug' FROM event_outbox WHERE project_id = $1 AND topic = 'project.created'`,
			project.ID).Scan(&orgID, &slug))
		assert.Equal(t, "org-create", orgID)
		assert.Equal(t, "acme-billing", slug)
	})

	t.Run("PROJ-004 a taken slug is refused and a derived one takes a number", func(t *testing.T) {
		f.createProject(t, "org-slug", "Ledger")

		_, err := f.svc.CreateProject(ctx, &domain.Project{OrgID: "org-slug", Name: "Other", Slug: "ledger"}, nil)
		require.ErrorIs(t, err, projects.ErrSlugTaken)

		second, _ := f.createProject(t, "org-slug", "Ledger")
		assert.Equal(t, "ledger-2", second.Slug)
	})

	t.Run("PROJ-005 a refused limit check creates nothing", func(t *testing.T) {
		before := f.count(t, `SELECT COUNT(*) FROM projects`)
		refusal := errors.New("project limit for the plan")

		_, err := f.svc.CreateProject(ctx, &domain.Project{OrgID: "org-limit", Name: "Over"},
			func(context.Context) error { return refusal })

		require.ErrorIs(t, err, projects.ErrLimitReached)
		require.ErrorIs(t, err, refusal)
		assert.Equal(t, before, f.count(t, `SELECT COUNT(*) FROM projects`))
		assert.Zero(t, f.count(t, `SELECT COUNT(*) FROM organizations WHERE external_ref = 'org-limit'`))
	})

	t.Run("PROJ-075 a create that fails part way leaves no row and no event", func(t *testing.T) {
		// Roles are seeded after the project and its environments are written.
		_, err := f.db.Pool.Exec(ctx, `
			CREATE FUNCTION refuse_role_seed() RETURNS trigger LANGUAGE plpgsql AS
			$$ BEGIN RAISE EXCEPTION 'role seed refused'; END $$;
			CREATE TRIGGER refuse_role_seed BEFORE INSERT ON project_roles
			FOR EACH ROW EXECUTE FUNCTION refuse_role_seed()`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := f.db.Pool.Exec(context.Background(),
				`DROP TRIGGER refuse_role_seed ON project_roles; DROP FUNCTION refuse_role_seed()`)
			assert.NoError(t, err)
		})
		counts := func() []int {
			return []int{
				f.count(t, `SELECT COUNT(*) FROM organizations`),
				f.count(t, `SELECT COUNT(*) FROM projects`),
				f.count(t, `SELECT COUNT(*) FROM environments`),
				f.count(t, `SELECT COUNT(*) FROM event_outbox`),
			}
		}
		before := counts()

		_, err = f.svc.CreateProject(ctx, &domain.Project{OrgID: "org-partial", Name: "Partial"}, nil)

		require.ErrorContains(t, err, "role seed refused")
		assert.Equal(t, before, counts())
	})
}

func TestDeleteProject(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()

	t.Run("PROJ-011 deleting an unknown project is not found", func(t *testing.T) {
		scope, err := store.NewProjectScope(uuid.Must(uuid.NewV7()).String())
		require.NoError(t, err)

		assert.ErrorIs(t, f.svc.DeleteProject(ctx, scope), projects.ErrProjectNotFound)
	})

	t.Run("PROJ-011 a project with an unfinished run is not deleted", func(t *testing.T) {
		project, scope := f.createProject(t, "org-delete", "Busy")
		job := f.createJob(t, project.ID, "", "")
		run := testutil.BuildRun(job, &testutil.RunOpts{Status: new(domain.RunStateQueued)})
		require.NoError(t, f.q.CreateRun(ctx, run))

		require.ErrorIs(t, f.svc.DeleteProject(ctx, scope), projects.ErrActiveRuns)
		_, err := f.svc.Project(ctx, scope)
		assert.NoError(t, err)
	})

	t.Run("PROJ-011 a database failure is not reported as not found", func(t *testing.T) {
		_, scope := f.createProject(t, "org-delete", "Unreachable")
		cancelled, cancel := context.WithCancel(ctx)
		cancel()

		err := f.svc.DeleteProject(cancelled, scope)

		require.ErrorIs(t, err, context.Canceled)
		require.NotErrorIs(t, err, projects.ErrProjectNotFound)
		_, err = f.svc.Project(ctx, scope)
		assert.NoError(t, err)
	})

	t.Run("a deleted project takes no writes and resolves no values", func(t *testing.T) {
		project, scope := f.createProject(t, "org-delete", "Gone")
		environmentID := f.environmentID(t, project.ID, "production")
		require.NoError(t, f.svc.UpdateEnvironment(ctx, scope, &domain.Environment{
			ID: environmentID, Name: "Production", Slug: "production",
			Variables: map[string]string{"ENDPOINT": "https://example.com"},
		}))
		require.NoError(t, f.svc.DeleteProject(ctx, scope))

		require.ErrorIs(t, f.svc.RequireWritable(ctx, scope), projects.ErrProjectNotFound)
		_, err := f.svc.Project(ctx, scope)
		require.ErrorIs(t, err, projects.ErrProjectNotFound)
		err = f.svc.CreateEnvironment(ctx, scope, &domain.Environment{Name: "late", Slug: "late"})
		require.ErrorIs(t, err, projects.ErrProjectNotFound)
		err = f.svc.CreateSecret(ctx, scope, &domain.JobSecret{SecretKey: "K", Value: domain.NewSecretValue([]byte("v"))})
		require.ErrorIs(t, err, projects.ErrProjectNotFound)
		_, err = f.svc.OpenVariables(ctx, scope, environmentID)
		require.ErrorIs(t, err, projects.ErrEnvironmentNotFound)
		job := uuid.Must(uuid.NewV7()).String()
		_, err = f.svc.OpenJobSecrets(ctx, scope, job, "")
		assert.ErrorIs(t, err, projects.ErrProjectNotFound)
	})

	t.Run("PROJ-013 creating a deleted slug inside the window revives the project", func(t *testing.T) {
		project, scope := f.createProject(t, "org-revive", "Phoenix")
		environmentID := f.environmentID(t, project.ID, "development")
		require.NoError(t, f.svc.DeleteProject(ctx, scope))

		again := &domain.Project{OrgID: "org-revive", Name: "Phoenix"}
		revived, err := f.svc.CreateProject(ctx, again, nil)

		require.NoError(t, err)
		assert.True(t, revived)
		assert.Equal(t, project.ID, again.ID)
		assert.Equal(t, environmentID, f.environmentID(t, project.ID, "development"))
		assert.Equal(t, len(domain.StandardEnvironmentSlugs),
			f.count(t, `SELECT COUNT(*) FROM environments WHERE project_id = $1`, project.ID))
		assert.Contains(t, f.topics(t, project.ID), "project.revived")
		assert.NoError(t, f.svc.RequireWritable(ctx, scope))
	})

	t.Run("PROJ-013 after the window the slug makes a new project", func(t *testing.T) {
		project, scope := f.createProject(t, "org-expired", "Phoenix")
		require.NoError(t, f.svc.DeleteProject(ctx, scope))
		_, err := f.db.Pool.Exec(ctx,
			`UPDATE projects SET deleted_at = NOW() - make_interval(secs => $2) WHERE id = $1`,
			project.ID, domain.ProjectReviveWindow.Seconds()+60)
		require.NoError(t, err)

		again := &domain.Project{OrgID: "org-expired", Name: "Phoenix"}
		revived, err := f.svc.CreateProject(ctx, again, nil)

		require.NoError(t, err)
		assert.False(t, revived)
		assert.NotEqual(t, project.ID, again.ID)
	})
}

func TestSuspendedProject(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	project, scope := f.createProject(t, "org-suspend", "Paused")

	t.Run("PROJ-014 a suspended project refuses work and still reads", func(t *testing.T) {
		suspended, err := f.svc.SetSuspended(ctx, scope, true)
		require.NoError(t, err)
		require.NotNil(t, suspended.SuspendedAt)

		require.ErrorIs(t, f.svc.RequireWritable(ctx, scope), projects.ErrProjectSuspended)
		_, err = f.svc.Project(ctx, scope)
		require.NoError(t, err)
		environments, err := f.svc.ListEnvironments(ctx, scope, 10, nil)
		require.NoError(t, err)
		assert.Len(t, environments, len(domain.StandardEnvironmentSlugs))
		_, err = f.svc.Settings(ctx, scope)
		require.NoError(t, err)

		resumed, err := f.svc.SetSuspended(ctx, scope, false)
		require.NoError(t, err)
		assert.Nil(t, resumed.SuspendedAt)
		require.NoError(t, f.svc.RequireWritable(ctx, scope))
		topics := f.topics(t, project.ID)
		assert.Contains(t, topics, "project.suspended")
		assert.Contains(t, topics, "project.resumed")
	})
}

func TestProjectEvents(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()

	t.Run("PROJ-076 every change publishes its event without any value", func(t *testing.T) {
		project, scope := f.createProject(t, "org-events", "Events")
		environment := &domain.Environment{Name: "QA", Slug: "qa", Variables: map[string]string{"TOKEN": "variable-canary"}}
		require.NoError(t, f.svc.CreateEnvironment(ctx, scope, environment))
		secret := &domain.JobSecret{SecretKey: "API_KEY", Value: domain.NewSecretValue([]byte("secret-canary"))}
		require.NoError(t, f.svc.CreateSecret(ctx, scope, secret))
		_, err := f.svc.UpdateSecret(ctx, scope, secret.ID, crypto.NewSecret([]byte("rotated-canary")))
		require.NoError(t, err)
		require.NoError(t, f.svc.DeleteSecret(ctx, scope, secret.ID))
		_, err = f.svc.ArchiveEnvironment(ctx, scope, environment.ID)
		require.NoError(t, err)
		_, err = f.svc.UnarchiveEnvironment(ctx, scope, environment.ID)
		require.NoError(t, err)
		timezone := "Europe/Lisbon"
		require.NoError(t, f.svc.UpdateSettings(ctx, scope, domain.ProjectSettingsPatch{Timezone: &timezone}))
		require.NoError(t, f.svc.DeleteEnvironment(ctx, scope, environment.ID))
		require.NoError(t, f.svc.DeleteProject(ctx, scope))

		topics := f.topics(t, project.ID)
		for _, topic := range []string{
			"project.created", "environment.created", "secret.created", "secret.updated", "secret.deleted",
			"environment.archived", "environment.unarchived", "project.settings_updated", "environment.deleted",
			"project.deleted",
		} {
			assert.Contains(t, topics, topic)
		}
		payloads := f.payloads(t, project.ID)
		for _, canary := range []string{"variable-canary", "secret-canary", "rotated-canary", "value_sealed"} {
			assert.NotContains(t, payloads, canary)
		}
	})

	t.Run("PROJ-076 a change that rolls back publishes nothing", func(t *testing.T) {
		project, scope := f.createProject(t, "org-events", "Rollback")
		before := f.topics(t, project.ID)
		abort := errors.New("abort")

		err := f.q.RunInTx(ctx, func(ctx context.Context, tx *store.Queries) error {
			require.NoError(t, projects.NewService(tx).CreateEnvironment(ctx, scope, &domain.Environment{Name: "QA", Slug: "qa"}))
			return abort
		})

		require.ErrorIs(t, err, abort)
		assert.Equal(t, before, f.topics(t, project.ID))
	})
}

func TestStoredSettings(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	project, scope := f.createProject(t, "org-settings", "Settings")

	t.Run("PROJ-021 a schedule with no timezone uses the project's", func(t *testing.T) {
		timezone := "America/Sao_Paulo"
		require.NoError(t, f.svc.UpdateSettings(ctx, scope, domain.ProjectSettingsPatch{Timezone: &timezone}))
		job := f.createJob(t, project.ID, "", "0 9 * * *")

		scheduled, err := f.q.ListCronJobs(ctx)

		require.NoError(t, err)
		require.Len(t, scheduled, 1)
		assert.Equal(t, job.ID, scheduled[0].ID)
		assert.Equal(t, timezone, scheduled[0].Timezone)
	})

	t.Run("DB-083 a stored value of the wrong shape is a typed error naming the column", func(t *testing.T) {
		require.NoError(t, f.svc.UpdateSettings(ctx, scope, domain.ProjectSettingsPatch{
			Preferences: &domain.ProjectPreferences{Description: "ok"},
		}))
		_, err := f.db.Pool.Exec(ctx,
			`UPDATE project_settings SET preferences = '{"unknown": true}' WHERE project_id = $1`, project.ID)
		require.NoError(t, err)

		_, err = f.svc.Settings(ctx, scope)

		var decodeErr *store.SettingsDecodeError
		require.ErrorAs(t, err, &decodeErr)
		assert.ErrorContains(t, err, "project_settings.preferences")
	})
}
