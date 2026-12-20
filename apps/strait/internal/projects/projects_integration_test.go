//go:build integration

package projects_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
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

// grantEveryAccess gives a user one row of each kind of access to a project, and its settings a row.
func (f serviceFixture) grantEveryAccess(t *testing.T, orgID, projectID, user string) {
	t.Helper()
	ctx := t.Context()
	org, err := f.q.ResolveOrgScope(ctx, orgID)
	require.NoError(t, err)
	require.NoError(t, f.q.AddOrgMember(ctx, org, user, domain.OrgRoleMember, time.Now()))
	var admin string
	require.NoError(t, f.db.Pool.QueryRow(ctx,
		`SELECT id::text FROM project_roles WHERE project_id = $1 AND name = 'admin'`, projectID).Scan(&admin))
	require.NoError(t, f.q.AssignMemberRole(ctx, &domain.ProjectMemberRole{ProjectID: projectID, UserID: user, RoleID: admin}))
	require.NoError(t, f.q.CreateResourcePolicy(ctx, &domain.ResourcePolicy{
		ProjectID: projectID, ResourceType: "job", ResourceID: testutil.ID("job"), UserID: user, Actions: []string{domain.PermissionJobsWrite},
	}))
	require.NoError(t, f.q.CreateTagPolicy(ctx, &domain.TagPolicy{
		ProjectID: projectID, ResourceType: "job", UserID: user, TagKey: "team", Actions: []string{domain.PermissionJobsWrite},
	}))
	require.NoError(t, f.q.CreateAPIKey(ctx, &domain.APIKey{
		ProjectID: projectID, Name: "key", KeyHash: crypto.HashAPIKey(uuid.NewString()), KeyPrefix: "strait_abcde", Scopes: []string{domain.PermissionJobsRead},
	}))
	for _, query := range []string{
		`INSERT INTO oidc_claim_mappings (project_id, claim_name, claim_value, role_id)
		 SELECT project_id, 'azp', 'bot', id FROM project_roles WHERE project_id = $1 AND name = 'viewer'`,
		`INSERT INTO project_settings (project_id) VALUES ($1) ON CONFLICT (project_id) DO NOTHING`,
	} {
		_, err := f.db.Pool.Exec(ctx, query, projectID)
		require.NoError(t, err)
	}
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
		production, err := f.svc.Environment(ctx, scope, environmentID)
		require.NoError(t, err)
		production.Variables = map[string]string{"ENDPOINT": "https://example.com"}
		require.NoError(t, f.svc.UpdateEnvironment(ctx, scope, production))
		require.NoError(t, f.svc.DeleteProject(ctx, scope))

		require.ErrorIs(t, f.svc.RequireWritable(ctx, scope), projects.ErrProjectNotFound)
		_, err = f.svc.Project(ctx, scope)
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

	t.Run("PROJ-110 a revived project keeps its settings and secrets and nobody's access", func(t *testing.T) {
		project, scope := f.createProject(t, "org-revive-access", "Phoenix")
		other, _ := f.createProject(t, "org-revive-access", "Bystander")
		for _, id := range []string{project.ID, other.ID} {
			f.grantEveryAccess(t, "org-revive-access", id, "alice")
		}
		require.NoError(t, f.svc.CreateSecret(ctx, scope, &domain.JobSecret{
			SecretKey: "TOKEN", Value: domain.NewSecretValue([]byte("v")), Environment: f.environmentID(t, project.ID, "production"),
		}))
		kept := []string{"environments", "secrets", "project_settings"}
		before := map[string]int{}
		for _, table := range kept {
			before[table] = f.count(t, `SELECT COUNT(*) FROM `+table+` WHERE project_id = $1`, project.ID)
			require.NotZero(t, before[table], table)
		}

		require.NoError(t, f.svc.DeleteProject(ctx, scope))
		revived, err := f.svc.CreateProject(ctx, &domain.Project{OrgID: "org-revive-access", Name: "Phoenix"}, nil)
		require.NoError(t, err)
		require.True(t, revived)

		for _, table := range kept {
			assert.Equal(t, before[table], f.count(t, `SELECT COUNT(*) FROM `+table+` WHERE project_id = $1`, project.ID), table)
		}
		for _, table := range []string{"project_member_roles", "resource_policies", "tag_policies", "api_keys", "oidc_claim_mappings"} {
			rows := `SELECT COUNT(*) FROM ` + table + ` WHERE project_id = $1`
			assert.Zero(t, f.count(t, rows, project.ID), table)
			assert.Equal(t, 1, f.count(t, rows, other.ID), "%s of another project", table)
		}
		assert.Equal(t, len(domain.BuiltInRolePermissions),
			f.count(t, `SELECT COUNT(*) FROM project_roles WHERE project_id = $1 AND is_system`, project.ID))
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

		scheduled, err := f.q.ListCronJobs(ctx, store.NewSystemScope("test"))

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

// appRoleStore is a store on appRolePool.
func (f serviceFixture) appRoleStore(t *testing.T) *store.Queries {
	t.Helper()
	return store.New(f.appRolePool(t))
}

// appRolePool connects as the application role and never sets a project, as a
// worker's pool does.
func (f serviceFixture) appRolePool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	cfg := f.db.Pool.Config().Copy()
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE strait_app")
		return err
	}
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// purgeRolePool logs in as strait_purge, as DATABASE_PURGE_URL does: an operator
// gives the role the migration made a password.
func (f serviceFixture) purgeRolePool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	const password = "purge-role-password"
	_, err := f.db.Pool.Exec(t.Context(), "ALTER ROLE strait_purge LOGIN PASSWORD '"+password+"'")
	require.NoError(t, err)
	cfg := f.db.Pool.Config().Copy()
	cfg.ConnConfig.User = "strait_purge"
	cfg.ConnConfig.Password = password
	cfg.AfterConnect = nil
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// signingStore is a store on pool that signs what it appends.
func (f serviceFixture) signingStore(t *testing.T, pool *pgxpool.Pool) *store.Queries {
	t.Helper()
	q := store.New(pool)
	auditKey, err := store.DeriveAuditSigningKey("purge-role-internal-secret")
	require.NoError(t, err)
	q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	q.SetAuditSigningKey(auditKey)
	return q
}

// requireDenied asserts the database refused query for lack of a privilege. The
// message tells that apart from a refusal the called function raises itself.
func requireDenied(t *testing.T, pool *pgxpool.Pool, query string) {
	t.Helper()
	_, err := pool.Exec(t.Context(), query)
	requirePermissionDenied(t, err, query)
}

func requirePermissionDenied(t *testing.T, err error, query string) {
	t.Helper()
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr, query)
	assert.Equal(t, "42501", pgErr.Code, query)
	assert.Contains(t, pgErr.Message, "permission denied", query)
}

// projectWithContent makes a project holding runs, a pipeline run with a child
// pipeline run, an environment tree, a secret and a connection.
func (f serviceFixture) projectWithContent(t *testing.T, orgID, name string, runs int) (*domain.Project, store.ProjectScope) {
	t.Helper()
	ctx := t.Context()
	project, scope := f.createProject(t, orgID, name)
	exec := func(query string, args ...any) {
		_, err := f.db.Pool.Exec(ctx, query, args...)
		require.NoError(t, err)
	}
	newID := func() string { return uuid.Must(uuid.NewV7()).String() }

	job := f.createJob(t, project.ID, "", "")
	exec(`INSERT INTO runs (id, definition_id, project_id, state, attempt, triggered_by, finished_at)
		SELECT uuidv7(), $1, $2, 'completed', 1, 'manual', now() FROM generate_series(1, $3::int)`, job.ID, project.ID, runs)
	exec(`INSERT INTO run_events (run_id, type) SELECT id, 'log' FROM runs WHERE project_id = $1`, project.ID)
	exec(`INSERT INTO run_outputs (run_id, output_key, value) SELECT id, 'k', '1' FROM runs WHERE project_id = $1`, project.ID)

	// A budget of the project and of a job, one of them breached, a reservation
	// and a hold, beside the organization's own budget.
	exec(`INSERT INTO cost_budgets (org_id, scope_kind, period, limit_microusd, on_breach)
		SELECT org_id, 'organization', 'month', 1, 'warn' FROM projects WHERE id = $1 ON CONFLICT DO NOTHING`, project.ID)
	exec(`WITH budget AS (
			INSERT INTO cost_budgets (project_id, scope_kind, period, limit_microusd, on_breach)
			VALUES ($1, 'project', 'day', 1, 'block') RETURNING id)
		INSERT INTO cost_budget_breaches (budget_id, period_key) SELECT id, 'today' FROM budget`, project.ID)
	exec(`INSERT INTO cost_budgets (project_id, scope_kind, scope_id, period, limit_microusd, on_breach)
		VALUES ($1, 'job', $2, 'run', 1, 'hold')`, project.ID, job.ID)
	exec(`INSERT INTO cost_reservations (run_id, project_id, job_id, claim_generation, amount_microusd)
		SELECT id, project_id, definition_id, 1, 1 FROM runs WHERE project_id = $1 LIMIT 1`, project.ID)
	exec(`INSERT INTO cost_holds (run_id, project_id, job_id, budget_ids, reason)
		SELECT id, project_id, definition_id, '{}', 'test' FROM runs WHERE project_id = $1 LIMIT 1`, project.ID)

	pipeline, step, parentRun, parentStep, childRun := newID(), newID(), newID(), newID(), newID()
	exec(`INSERT INTO pipelines (id, project_id, name, slug) VALUES ($1, $2, 'flow', $3)`, pipeline, project.ID, pipeline)
	exec(`INSERT INTO runs (kind, max_parallel_steps, id, definition_id, project_id, state) VALUES ('pipeline', 0, $1, $2, $3, 'completed')`, parentRun, pipeline, project.ID)
	exec(`INSERT INTO pipeline_step_runs (id, pipeline_run_id, pipeline_step_id, step_ref) VALUES ($1, $2, $3, 'a')`,
		parentStep, parentRun, step)
	exec(`INSERT INTO runs (kind, max_parallel_steps, id, definition_id, project_id, state, pipeline_step_run_id) VALUES ('pipeline', 0, $1, $2, $3, 'completed', $4)`,
		childRun, pipeline, project.ID, parentStep)
	exec(`INSERT INTO pipeline_step_runs (id, pipeline_run_id, pipeline_step_id, step_ref) VALUES ($1, $2, $3, 'a')`,
		newID(), childRun, step)

	production := f.environmentID(t, project.ID, "production")
	exec(`INSERT INTO environments (project_id, name, slug, parent_environment_id) VALUES ($1, 'preview', 'preview', $2)`,
		project.ID, production)
	require.NoError(t, f.svc.CreateSecret(ctx, scope, &domain.JobSecret{SecretKey: "K", Value: domain.NewSecretValue([]byte("v"))}))
	environment, err := store.NewScope(project.ID, production)
	require.NoError(t, err)
	require.NoError(t, f.connections.Connect(ctx, environment,
		&domain.Connection{Provider: "openai", ExternalAccountID: "acct"}, crypto.NewSecretString("token")))
	return project, scope
}

// rowsByTable counts a project's rows in every table that names a project.
func (f serviceFixture) rowsByTable(t *testing.T, projectID string) map[string]int {
	t.Helper()
	rows, err := f.db.Pool.Query(t.Context(), `
		SELECT p.relname::text FROM pg_attribute a
		JOIN pg_class p ON p.oid = a.attrelid
		WHERE p.relnamespace = 'public'::regnamespace AND p.relkind IN ('r', 'p') AND NOT p.relispartition
		  AND a.attname = 'project_id' AND NOT a.attisdropped`)
	require.NoError(t, err)
	tables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	require.NotEmpty(t, tables)
	counts := map[string]int{}
	for _, table := range tables {
		if n := f.count(t, `SELECT count(*) FROM `+table+` WHERE project_id::text = $1`, projectID); n > 0 {
			counts[table] = n
		}
	}
	return counts
}

func (f serviceFixture) deletedAgo(t *testing.T, projectID string, ago time.Duration) {
	t.Helper()
	_, err := f.db.Pool.Exec(t.Context(), `UPDATE projects SET deleted_at = $2 WHERE id = $1`, projectID, time.Now().Add(-ago))
	require.NoError(t, err)
}

func purgeAll(t *testing.T, purger projects.Purger, projectID string) {
	t.Helper()
	for range 100 {
		_, done, err := purger.PurgeBatch(t.Context(), projectID, time.Now())
		require.NoError(t, err)
		if done {
			return
		}
	}
	require.Fail(t, "the purge does not finish")
}

func TestPurgeProject(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	const day = 24 * time.Hour
	purger := projects.NewPurger(f.appRoleStore(t))
	_, otherScope := f.projectWithContent(t, "org-purge", "Neighbour", 3)
	otherBefore := f.rowsByTable(t, otherScope.ProjectID())

	t.Run("PROJ-012 a deleted project keeps its rows at 29 days and loses them at 31", func(t *testing.T) {
		project, scope := f.projectWithContent(t, "org-purge", "Doomed", 3)
		require.NoError(t, f.svc.DeleteProject(ctx, scope))

		f.deletedAgo(t, project.ID, 29*day)
		due, err := purger.Due(ctx, time.Now())
		require.NoError(t, err)
		assert.NotContains(t, due, project.ID)
		purgeAll(t, purger, project.ID)
		assert.Equal(t, 3, f.count(t, `SELECT count(*) FROM runs WHERE project_id = $1 AND kind = 'job'`, project.ID))
		assert.Equal(t, 2, f.count(t, `SELECT count(*) FROM runs WHERE project_id = $1 AND kind = 'pipeline'`, project.ID))

		f.deletedAgo(t, project.ID, 31*day)
		due, err = purger.Due(ctx, time.Now())
		require.NoError(t, err)
		assert.Contains(t, due, project.ID)
		purgeAll(t, purger, project.ID)

		assert.Zero(t, f.count(t, `SELECT count(*) FROM projects WHERE id = $1`, project.ID))
		for table, n := range f.rowsByTable(t, project.ID) {
			switch table {
			case "record_entries", "record_heads", "record_checkpoints", "record_legal_holds",
				"audit_events_deadletter", "audit_signing_keys", "project_tombstones":
			default:
				assert.Failf(t, "rows left behind", "%d rows in %s", n, table)
			}
		}
		assert.Zero(t, f.count(t, `SELECT count(*) FROM run_outputs o WHERE NOT EXISTS (SELECT 1 FROM runs r WHERE r.id = o.run_id)`))
		assert.Zero(t, f.count(t, `SELECT count(*) FROM pipeline_step_runs s
			WHERE NOT EXISTS (SELECT 1 FROM runs w WHERE w.id = s.pipeline_run_id)`))
		assert.Equal(t, otherBefore, f.rowsByTable(t, otherScope.ProjectID()), "DB-079 another project is untouched")
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM cost_budgets WHERE scope_kind = 'organization'`),
			"the organization keeps its budget")
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM cost_budget_breaches`), "only the neighbour's breach is left")
	})

	t.Run("DB-079 a large project is purged in bounded batches and cannot be revived once started", func(t *testing.T) {
		project, scope := f.projectWithContent(t, "org-purge-large", "Large", 1500)
		require.NoError(t, f.svc.DeleteProject(ctx, scope))
		f.deletedAgo(t, project.ID, 31*day)

		deleted, done, err := purger.PurgeBatch(ctx, project.ID, time.Now())
		require.NoError(t, err)
		assert.False(t, done)
		assert.LessOrEqual(t, deleted, int64(1000))
		assert.Positive(t, f.count(t, `SELECT count(*) FROM runs WHERE project_id = $1`, project.ID))

		// A create that began inside the window sees it as still open.
		f.deletedAgo(t, project.ID, day)
		again := &domain.Project{OrgID: "org-purge-large", Name: "Large"}
		revived, err := f.svc.CreateProject(ctx, again, nil)
		require.NoError(t, err)
		assert.False(t, revived)
		assert.NotEqual(t, project.ID, again.ID)

		f.deletedAgo(t, project.ID, 31*day)
		purgeAll(t, purger, project.ID)
		assert.Zero(t, f.count(t, `SELECT count(*) FROM runs WHERE project_id = $1`, project.ID))
	})
}

// A project delete is named once in the platform chain, whichever way it was
// made, so that the operator hears of it while the project can be revived.
func TestAnnounceProjectDelete(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	system := store.NewSystemScope("test")
	app := f.signingStore(t, f.appRolePool(t))

	due := func(t *testing.T, projectID string) []domain.ProjectDelete {
		t.Helper()
		all, err := app.ListUnannouncedProjectDeletes(ctx, system, 100)
		require.NoError(t, err)
		return slices.DeleteFunc(all, func(d domain.ProjectDelete) bool { return d.ProjectID != projectID })
	}
	announce := func(t *testing.T, deleted domain.ProjectDelete) bool {
		t.Helper()
		announced, err := app.AnnounceProjectDelete(ctx, system, deleted)
		require.NoError(t, err)
		return announced
	}
	platformEntries := func(t *testing.T, projectID string) int {
		t.Helper()
		return f.count(t, `SELECT count(*) FROM record_entries
			WHERE project_id = '00000000-0000-0000-0000-000000000000' AND action = $1 AND subject_id = $2`,
			domain.AuditActionProjectDeleteRequested, projectID)
	}
	recreate := func(t *testing.T, orgID, name string) {
		t.Helper()
		revived, err := f.svc.CreateProject(ctx, &domain.Project{OrgID: orgID, Name: name}, nil)
		require.NoError(t, err)
		require.True(t, revived)
	}

	// raced lets eight schedulers act on one listed delete and returns how many
	// say they announced it.
	raced := func(t *testing.T, deleted domain.ProjectDelete) int32 {
		t.Helper()
		var announced atomic.Int32
		wg := tasks.New(t)
		for range 8 {
			wg.Go(func() {
				ok, err := app.AnnounceProjectDelete(ctx, system, deleted)
				if assert.NoError(t, err) && ok {
					announced.Add(1)
				}
			})
		}
		wg.Wait()
		return announced.Load()
	}

	// The platform chain has no head row to lock until its first entry.
	t.Run("two schedulers announce the first delete of an install once", func(t *testing.T) {
		require.Zero(t, f.count(t, `SELECT count(*) FROM record_heads
			WHERE project_id = '00000000-0000-0000-0000-000000000000'`))
		project, scope := f.createProject(t, "org-alert", "First")
		require.NoError(t, f.svc.DeleteProject(ctx, scope))
		listed := due(t, project.ID)
		require.Len(t, listed, 1)

		assert.EqualValues(t, 1, raced(t, listed[0]))
		assert.Equal(t, 1, platformEntries(t, project.ID))
	})

	t.Run("each delete is announced once, and a delete after a revive again", func(t *testing.T) {
		project, scope := f.createProject(t, "org-alert", "Twice")
		require.Empty(t, due(t, project.ID))
		require.NoError(t, f.svc.DeleteProject(ctx, scope))

		first := due(t, project.ID)
		require.Len(t, first, 1)
		assert.Equal(t, "org-alert", first[0].OrgID)
		assert.True(t, announce(t, first[0]))
		assert.False(t, announce(t, first[0]), "the list can be stale")
		assert.Empty(t, due(t, project.ID))

		var details, signature string
		require.NoError(t, f.db.Pool.QueryRow(ctx, `
			SELECT data::text, signature FROM record_entries
			WHERE project_id = '00000000-0000-0000-0000-000000000000' AND action = $1 AND subject_id = $2`,
			domain.AuditActionProjectDeleteRequested, project.ID).Scan(&details, &signature))
		assert.NotEmpty(t, signature)
		assert.JSONEq(t, fmt.Sprintf(`{"project_id":%q,"org_id":"org-alert","deleted_at":%q,"erase_after":%q}`,
			project.ID, first[0].DeletedAt.UTC().Format("2006-01-02T15:04:05.000000Z"),
			first[0].EraseAfter().UTC().Format(time.RFC3339)), details)

		recreate(t, "org-alert", "Twice")
		require.NoError(t, f.svc.DeleteProject(ctx, scope))
		second := due(t, project.ID)
		require.Len(t, second, 1)
		assert.True(t, announce(t, second[0]))
		assert.Equal(t, 2, platformEntries(t, project.ID))
	})

	t.Run("a delete made with SQL by the application role is announced", func(t *testing.T) {
		project, _ := f.createProject(t, "org-alert", "Direct")
		_, err := f.appRolePool(t).Exec(ctx,
			`WITH scope AS (SELECT set_config('app.platform_scope', 'on', true))
			 UPDATE projects SET deleted_at = now() FROM scope WHERE id = $1`, project.ID)
		require.NoError(t, err)

		assert.Len(t, due(t, project.ID), 1)
	})

	t.Run("two schedulers announce it once", func(t *testing.T) {
		project, scope := f.createProject(t, "org-alert", "Raced")
		require.NoError(t, f.svc.DeleteProject(ctx, scope))
		listed := due(t, project.ID)
		require.Len(t, listed, 1)

		assert.EqualValues(t, 1, raced(t, listed[0]))
		assert.Equal(t, 1, platformEntries(t, project.ID))
	})

	t.Run("a project revived since it was listed is not announced", func(t *testing.T) {
		project, scope := f.createProject(t, "org-alert", "Revived")
		require.NoError(t, f.svc.DeleteProject(ctx, scope))
		listed := due(t, project.ID)
		require.Len(t, listed, 1)
		recreate(t, "org-alert", "Revived")

		assert.False(t, announce(t, listed[0]))
		assert.Zero(t, platformEntries(t, project.ID))
	})

	t.Run("the platform chain still verifies", func(t *testing.T) {
		result, err := app.VerifyAuditChain(ctx, "")
		require.NoError(t, err)
		assert.True(t, result.Valid, "%+v", result)
	})
}

// The Record of a project goes only after its purge: the database refuses a
// project that is live, still being purged, not seen deleted for the window, or
// under a legal hold, and the delete is named in the platform chain.
func TestPurgeProjectRecord(t *testing.T) {
	f := newServiceFixture(t)
	ctx := t.Context()
	const day = 24 * time.Hour
	app := f.appRoleStore(t)
	purgePool := f.purgeRolePool(t)
	records := f.signingStore(t, purgePool)
	purger := projects.NewPurger(app).WithRecordStore(records)

	exec := func(t *testing.T, query string, args ...any) {
		t.Helper()
		_, err := f.db.Pool.Exec(ctx, query, args...)
		require.NoError(t, err)
	}
	// withRecord makes a project whose chain holds five entries.
	withRecord := func(t *testing.T, name string) (*domain.Project, store.ProjectScope) {
		t.Helper()
		project, scope := f.createProject(t, "org-record-purge", name)
		for range 5 {
			require.NoError(t, f.q.AppendAuditEvents(ctx, &domain.AuditEvent{
				ProjectID: project.ID, ActorID: "user-1", ActorType: "user",
				Action: domain.AuditActionAuditChainVerified, ResourceType: "record",
			}))
		}
		return project, scope
	}
	entries := func(t *testing.T, projectID string) int {
		t.Helper()
		return f.count(t, `SELECT count(*) FROM record_entries WHERE project_id = $1`, projectID)
	}
	// seenDeletedAgo moves the time the database saw the delete, which the
	// application role cannot.
	seenDeletedAgo := func(t *testing.T, projectID string, ago time.Duration) {
		t.Helper()
		exec(t, `UPDATE project_tombstones SET deleted_at = $2 WHERE project_id = $1`, projectID, time.Now().Add(-ago))
	}
	purge := func(t *testing.T, scope store.ProjectScope) {
		t.Helper()
		require.NoError(t, f.svc.DeleteProject(ctx, scope))
		f.deletedAgo(t, scope.ProjectID(), 31*day)
		purgeAll(t, purger, scope.ProjectID())
	}
	refused := func(t *testing.T, projectID, reason string) {
		t.Helper()
		before := entries(t, projectID)
		_, _, err := purger.PurgeRecordBatch(ctx, projectID)
		require.ErrorContains(t, err, reason)
		assert.Equal(t, before, entries(t, projectID))
		due, err := purger.DueRecords(ctx)
		require.NoError(t, err)
		assert.NotContains(t, due, projectID)
	}

	neighbour, _ := withRecord(t, "Neighbour")
	neighbourEntries := entries(t, neighbour.ID)

	t.Run("a live or not yet purged project keeps its record", func(t *testing.T) {
		project, scope := withRecord(t, "Live")
		refused(t, project.ID, "has not finished its purge")

		require.NoError(t, f.svc.DeleteProject(ctx, scope))
		seenDeletedAgo(t, project.ID, 31*day)
		refused(t, project.ID, "has not finished its purge")

		// Reviving forgets that the project was deleted.
		again := &domain.Project{OrgID: "org-record-purge", Name: "Live"}
		revived, err := f.svc.CreateProject(ctx, again, nil)
		require.NoError(t, err)
		require.True(t, revived)
		assert.Zero(t, f.count(t, `SELECT count(*) FROM project_tombstones WHERE project_id = $1`, project.ID))
	})

	t.Run("a backdated project row does not open the record", func(t *testing.T) {
		project, scope := withRecord(t, "Backdated")
		purge(t, scope)
		refused(t, project.ID, "has not finished its purge")
	})

	t.Run("a legal hold keeps the record until it is released", func(t *testing.T) {
		project, scope := withRecord(t, "Held")
		exec(t, `INSERT INTO record_legal_holds (project_id, reason, from_seq) VALUES ($1, 'case', 3)`, project.ID)
		purge(t, scope)
		seenDeletedAgo(t, project.ID, 31*day)
		refused(t, project.ID, "legal hold")

		chains, err := f.q.ListRecordChains(ctx, store.NewSystemScope("test"))
		require.NoError(t, err)
		for _, chain := range chains {
			assert.NotEqual(t, project.ID, chain.ProjectID(), "retention leaves a purged chain alone")
		}

		exec(t, `UPDATE record_legal_holds SET released_at = now() WHERE project_id = $1`, project.ID)
		due, err := purger.DueRecords(ctx)
		require.NoError(t, err)
		assert.Contains(t, due, project.ID)
	})

	t.Run("the whole chain goes in batches and the platform chain names it", func(t *testing.T) {
		project, scope := withRecord(t, "Doomed")
		exec(t, `INSERT INTO audit_events_deadletter (project_id, action, resource_type) VALUES ($1, 'x', 'y')`, project.ID)
		purge(t, scope)
		seenDeletedAgo(t, project.ID, 31*day)
		var lastSeq int64
		var lastHash string
		require.NoError(t, f.db.Pool.QueryRow(ctx,
			`SELECT last_seq, last_hash FROM record_heads WHERE project_id = $1`, project.ID).Scan(&lastSeq, &lastHash))
		total := int64(entries(t, project.ID))

		// The chain is due, so only the missing privilege stops this call.
		_, err := app.PurgeRecordBatch(ctx, scope, 2)
		requirePermissionDenied(t, err, "record_purge_project as strait_app")
		assert.Equal(t, total, int64(entries(t, project.ID)))

		first, err := records.PurgeRecordBatch(ctx, scope, 2)
		require.NoError(t, err)
		assert.Equal(t, store.PurgeBatch{Deleted: 2}, first)
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM record_heads WHERE project_id = $1`, project.ID))

		rest, err := records.PurgeRecordBatch(ctx, scope, 1000)
		require.NoError(t, err)
		assert.Equal(t, store.PurgeBatch{Deleted: total - 2, Done: true}, rest)
		for table := range f.rowsByTable(t, project.ID) {
			assert.Equal(t, "project_tombstones", table)
		}

		var details, signature string
		var seq int64
		require.NoError(t, f.db.Pool.QueryRow(ctx, `
			SELECT data::text, signature, seq FROM record_entries
			WHERE project_id = '00000000-0000-0000-0000-000000000000' AND action = $1 AND subject_id = $2`,
			domain.AuditActionRecordPurged, project.ID).Scan(&details, &signature, &seq))
		assert.NotEmpty(t, signature)
		assert.JSONEq(t, fmt.Sprintf(`{"project_id":%q,"last_seq":%d,"last_hash":%q}`, project.ID, lastSeq, lastHash), details)
		assert.Equal(t, 1, f.count(t, `SELECT count(*) FROM event_outbox
			WHERE project_id = '00000000-0000-0000-0000-000000000000' AND topic = $1
			  AND (payload->>'first_seq')::bigint = $2 AND (payload->>'last_seq')::bigint = $2`,
			store.RecordAppendedTopic, seq), "the append is announced on the platform chain")
		verified, err := f.signingStore(t, f.appRolePool(t)).VerifyAuditChain(ctx, "")
		require.NoError(t, err)
		assert.True(t, verified.Valid, "%+v", verified)
		assert.Equal(t, neighbourEntries, entries(t, neighbour.ID), "another project's record is untouched")
	})

	t.Run("the application role has no way in", func(t *testing.T) {
		pool := f.appRolePool(t)
		call := `SELECT record_purge_project('` + neighbour.ID + `', 10)`
		for _, query := range []string{
			call,
			`UPDATE project_tombstones SET purged_at = now()`,
			`INSERT INTO project_tombstones (project_id) VALUES ('` + neighbour.ID + `')`,
			`DELETE FROM record_heads WHERE project_id = '` + neighbour.ID + `'`,
		} {
			requireDenied(t, pool, query)
		}
		// A grant on every function is undone by restricting the role again.
		exec(t, `GRANT EXECUTE ON FUNCTION record_purge_project(uuid, bigint) TO strait_app`)
		exec(t, `SELECT record_restrict_role('strait_app')`)
		requireDenied(t, pool, call)
	})

	t.Run("the purge role can do nothing else", func(t *testing.T) {
		var superuser, bypassRLS, appMember bool
		require.NoError(t, f.db.Pool.QueryRow(ctx, `
			SELECT rolsuper, rolbypassrls, pg_has_role('strait_app', 'strait_purge', 'MEMBER')
			FROM pg_roles WHERE rolname = 'strait_purge'`).Scan(&superuser, &bypassRLS, &appMember))
		assert.False(t, superuser)
		assert.False(t, bypassRLS)
		assert.False(t, appMember, "the application role must not inherit the delete")

		for _, query := range []string{
			`SELECT 1 FROM record_entries`,
			`DELETE FROM record_entries`,
			`UPDATE record_entries SET action = 'x'`,
			`DELETE FROM record_heads`,
			`DELETE FROM record_legal_holds`,
			`UPDATE project_tombstones SET purged_at = now()`,
			`SELECT 1 FROM projects`,
			`DELETE FROM audit_signing_keys`,
			`SELECT record_trim('` + neighbour.ID + `', 1)`,
		} {
			requireDenied(t, purgePool, query)
		}
	})
}
