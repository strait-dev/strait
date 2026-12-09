//go:build integration

package store_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// orgFixture is an organization of two projects and a project of another
// organization, each holding rows of every kind an organization limit counts.
type orgFixture struct {
	orgID, a, b, outsider string
}

func seedOrgFixture(t *testing.T, ctx context.Context, owner *store.Queries) orgFixture {
	t.Helper()
	f := orgFixture{orgID: "org-" + newID(), a: newID(), b: newID(), outsider: newID()}
	for id, org := range map[string]string{f.a: f.orgID, f.b: f.orgID, f.outsider: "org-" + newID()} {
		require.NoError(t, owner.CreateProject(ctx, &domain.Project{ID: id, OrgID: org, Name: "p-" + id}))
	}
	cron := "0 * * * *"
	for _, id := range []string{f.a, f.outsider} {
		for _, insert := range []string{
			`INSERT INTO environments (project_id, name, slug) VALUES ($1, 'e', 'e')`,
			`INSERT INTO log_drains (project_id, name, endpoint_url) VALUES ($1, 'd', 'https://example.com')`,
			`INSERT INTO webhook_subscriptions (project_id, webhook_url, secret) VALUES ($1, 'https://example.com', 's')`,
			`INSERT INTO workflows (project_id, name, slug, cron) VALUES ($1, 'w', 'w', '0 * * * *')`,
		} {
			_, err := testDB.Pool.Exec(ctx, insert, id)
			require.NoError(t, err, insert)
		}
		testutil.MustCreateJob(t, ctx, owner, &testutil.JobOpts{ProjectID: &id, Cron: &cron})
	}
	for _, id := range []string{f.a, f.b, f.outsider} {
		job := testutil.MustCreateJob(t, ctx, owner, &testutil.JobOpts{ProjectID: &id})
		testutil.MustCreateRun(t, ctx, owner, job, nil)
	}
	return f
}

// Every organization-wide limit and list adds up the whole organization, also
// when the request that asks runs held to one of its projects. A count that saw
// only that project would let each project take the limit again.
func TestOrganizationLimitsSpanEveryProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	owner := mustStore(t)
	app := appRolePool(t, ctx, pgx.QueryExecModeCacheStatement, nil)
	q := store.NewWithContextRouting(store.NewScopedPool(app, app, false))
	f := seedOrgFixture(t, ctx, owner)

	inB := func(t *testing.T, fn func(ctx context.Context) error) error {
		t.Helper()
		return q.WithTx(store.ProjectScopedContext(ctx, f.b), func(txCtx context.Context, _ store.DBTX) error { return fn(txCtx) })
	}

	t.Run("DB-025 the counts see the other project's rows", func(t *testing.T) {
		require.NoError(t, inB(t, func(ctx context.Context) error {
			for name, count := range map[string]func(context.Context, string) (int, error){
				"environments":          q.CountEnvironmentsByOrg,
				"log drains":            q.CountLogDrainsByOrg,
				"webhook subscriptions": q.CountWebhookSubscriptionsByOrg,
			} {
				n, err := count(ctx, f.orgID)
				require.NoError(t, err, name)
				assert.Equal(t, 1, n, name)
			}
			n, err := q.CountCronJobsByOrg(ctx, f.orgID)
			require.NoError(t, err)
			assert.Equal(t, 2, n, "a cron job and a cron workflow")
			return nil
		}))
	})

	t.Run("DB-025 a limit held by another project refuses the create", func(t *testing.T) {
		require.NoError(t, inB(t, func(ctx context.Context) error {
			env := &domain.Environment{ProjectID: f.b, Name: "mine", Slug: "mine"}
			assert.ErrorIs(t, q.CreateEnvironmentWithOrgLimit(ctx, scopedProject(f.b), env, f.orgID, 1), store.ErrEnvironmentLimitExceeded)

			drain := &domain.LogDrain{ProjectID: f.b, Name: "mine", DrainType: "http", EndpointURL: "https://example.com", AuthType: "none", Enabled: true}
			assert.ErrorIs(t, q.CreateLogDrainWithOrgLimit(ctx, drain, f.orgID, 1), store.ErrLogDrainLimitExceeded)

			assert.ErrorIs(t, q.EnforceCronScheduleLimit(ctx, f.orgID, 2), store.ErrCronScheduleLimitExceeded)
			assert.NoError(t, q.EnforceCronScheduleLimit(ctx, f.orgID, 3))
			return nil
		}))
		var created int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM environments WHERE project_id = $1) + (SELECT count(*) FROM log_drains WHERE project_id = $1)`, f.b).Scan(&created))
		assert.Zero(t, created)
	})

	t.Run("DB-025 the organization lists span its projects and no other", func(t *testing.T) {
		org := scopedOrg(ctx, owner, f.orgID)
		require.NoError(t, inB(t, func(ctx context.Context) error {
			runs, err := q.ListRunsByOrg(ctx, org, 50, nil)
			require.NoError(t, err)
			assert.ElementsMatch(t, []string{f.a, f.b}, projectsOf(runs, func(r domain.JobRun) string { return r.ProjectID }))
			jobs, err := q.ListJobsByOrg(ctx, org, 50, nil)
			require.NoError(t, err)
			assert.ElementsMatch(t, []string{f.a, f.a, f.b}, projectsOf(jobs, func(j domain.Job) string { return j.ProjectID }))
			return nil
		}))
	})

	t.Run("DB-025 a read held to one project still lists the organization", func(t *testing.T) {
		org := scopedOrg(ctx, owner, f.orgID)
		readCtx, _ := store.ContextWithReadScope(ctx, f.b, time.Second)
		wide, ok := store.ContextAcrossProjects(readCtx)
		require.True(t, ok)
		runs, err := q.ListRunsByOrg(wide, org, 50, nil)
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{f.a, f.b}, projectsOf(runs, func(r domain.JobRun) string { return r.ProjectID }))
	})

	t.Run("DB-025 requests of two projects cannot both take the last place", func(t *testing.T) {
		mustClean(t, ctx)
		f := seedOrgFixture(t, ctx, owner)
		_, err := testDB.Pool.Exec(ctx, `DELETE FROM environments WHERE project_id = $1`, f.a)
		require.NoError(t, err)

		results := make(chan error, 2)
		var wg sync.WaitGroup
		for _, project := range []string{f.a, f.b} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				results <- q.WithTx(store.ProjectScopedContext(ctx, project), func(txCtx context.Context, _ store.DBTX) error {
					env := &domain.Environment{ProjectID: project, Name: "last", Slug: "last"}
					return q.CreateEnvironmentWithOrgLimit(txCtx, scopedProject(project), env, f.orgID, 1)
				})
			}()
		}
		wg.Wait()
		close(results)

		var created, refused int
		for err := range results {
			switch err {
			case nil:
				created++
			default:
				require.ErrorIs(t, err, store.ErrEnvironmentLimitExceeded)
				refused++
			}
		}
		assert.Equal(t, 1, created)
		assert.Equal(t, 1, refused)
	})
}

func projectsOf[T any](rows []T, project func(T) string) []string {
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		out = append(out, project(row))
	}
	return out
}
