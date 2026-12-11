//go:build integration

package store_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
)

// The test database user bypasses row level security, so every refusal below
// comes from the statement's own filter.

const scopedTestEncryptionKey = "0123456789abcdef0123456789abcdef"

type scopedTenant struct {
	org     string
	id      string
	project store.ProjectScope
}

func newScopedTenant(t *testing.T, ctx context.Context, q *store.Queries) scopedTenant {
	t.Helper()
	tenant := scopedTenant{org: "org-" + newID(), id: newID()}
	tenant.project = scopedProject(tenant.id)
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: tenant.id, OrgID: tenant.org, Name: "scoped"}))
	return tenant
}

func newScopedEnvironment(t *testing.T, ctx context.Context, q *store.Queries, owner scopedTenant, vars map[string]string) *domain.Environment {
	t.Helper()
	slug := "env-" + newID()
	env := &domain.Environment{Name: slug, Slug: slug, Variables: vars}
	require.NoError(t, q.CreateEnvironment(ctx, owner.project, env))
	return env
}

func newScopedGroup(t *testing.T, ctx context.Context, q *store.Queries, owner scopedTenant) *domain.JobGroup {
	t.Helper()
	slug := "group-" + newID()
	group := &domain.JobGroup{Name: slug, Slug: slug}
	require.NoError(t, q.CreateJobGroup(ctx, owner.project, group))
	return group
}

func newGroupedJob(t *testing.T, ctx context.Context, q *store.Queries, owner scopedTenant, groupID string) *domain.Job {
	t.Helper()
	job := mustCreateJob(t, ctx, q, owner.id)
	_, err := testDB.Pool.Exec(ctx, `UPDATE jobs SET group_id = $2 WHERE id = $1`, job.ID, groupID)
	require.NoError(t, err)
	return job
}

func environmentScope(t *testing.T, owner scopedTenant, environmentID string) store.Scope {
	t.Helper()
	scope, err := store.NewScope(owner.id, environmentID)
	require.NoError(t, err)
	return scope
}

func jobPaused(t *testing.T, ctx context.Context, jobID string) bool {
	t.Helper()
	var paused bool
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COALESCE(paused, FALSE) FROM jobs WHERE id = $1`, jobID).Scan(&paused))
	return paused
}

func environmentIDs(envs []domain.Environment) []string {
	ids := make([]string, 0, len(envs))
	for _, env := range envs {
		ids = append(ids, env.ID)
	}
	return ids
}

func TestScopedReads(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	a, b := newScopedTenant(t, ctx, q), newScopedTenant(t, ctx, q)
	envA, otherEnvA := newScopedEnvironment(t, ctx, q, a, nil), newScopedEnvironment(t, ctx, q, a, nil)
	groupA := newScopedGroup(t, ctx, q, a)

	t.Run("DB-001 a row of the scope's project and environment is returned", func(t *testing.T) {
		got, err := q.GetEnvironment(ctx, a.project, envA.ID)
		require.NoError(t, err)
		assert.Equal(t, envA.ID, got.ID)
		assert.Equal(t, a.id, got.ProjectID)

		got, err = q.GetEnvironment(ctx, environmentScope(t, a, envA.ID), envA.ID)
		require.NoError(t, err)
		assert.Equal(t, envA.ID, got.ID)

		group, err := q.GetJobGroup(ctx, a.project, groupA.ID)
		require.NoError(t, err)
		assert.Equal(t, groupA.ID, group.ID)

		project, err := q.GetProject(ctx, a.project)
		require.NoError(t, err)
		assert.Equal(t, a.id, project.ID)
	})

	t.Run("DB-002 another project's row reads like a missing one", func(t *testing.T) {
		_, foreign := q.GetEnvironment(ctx, b.project, envA.ID)
		_, missing := q.GetEnvironment(ctx, b.project, newID())
		require.ErrorIs(t, foreign, store.ErrEnvironmentNotFound)
		require.ErrorIs(t, missing, store.ErrEnvironmentNotFound)
		assert.Equal(t, missing.Error(), foreign.Error())

		_, foreign = q.GetJobGroup(ctx, b.project, groupA.ID)
		_, missing = q.GetJobGroup(ctx, b.project, newID())
		require.ErrorIs(t, foreign, store.ErrJobGroupNotFound)
		require.ErrorIs(t, missing, store.ErrJobGroupNotFound)
		assert.Equal(t, missing.Error(), foreign.Error())
	})

	t.Run("DB-003 another environment of the same project is not found", func(t *testing.T) {
		bound := environmentScope(t, a, envA.ID)

		_, err := q.GetEnvironment(ctx, bound, otherEnvA.ID)
		require.ErrorIs(t, err, store.ErrEnvironmentNotFound)
		_, err = q.GetResolvedEnvironmentVariables(ctx, bound, otherEnvA.ID)
		require.ErrorIs(t, err, store.ErrEnvironmentNotFound)

		listed, err := q.ListEnvironments(ctx, bound, 10, nil)
		require.NoError(t, err)
		assert.Equal(t, []string{envA.ID}, environmentIDs(listed))
	})
}

func TestScopedListCursor(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	a, b := newScopedTenant(t, ctx, q), newScopedTenant(t, ctx, q)

	envs := make([]*domain.Environment, 0, 3)
	groups := make([]*domain.JobGroup, 0, 3)
	for range 3 {
		envs = append(envs, newScopedEnvironment(t, ctx, q, a, nil))
		groups = append(groups, newScopedGroup(t, ctx, q, a))
		newScopedEnvironment(t, ctx, q, b, nil)
		newScopedGroup(t, ctx, q, b)
	}
	newestEnvB := newScopedEnvironment(t, ctx, q, b, nil)
	newestGroupB := newScopedGroup(t, ctx, q, b)

	t.Run("DB-006 a cursor taken from another project is only a position", func(t *testing.T) {
		listedEnvs, err := q.ListEnvironments(ctx, a.project, 10, new(domain.NewPageCursor(newestEnvB.CreatedAt, newestEnvB.ID)))
		require.NoError(t, err)
		assert.ElementsMatch(t, []string{envs[0].ID, envs[1].ID, envs[2].ID}, environmentIDs(listedEnvs))

		listedGroups, err := q.ListJobGroups(ctx, a.project, 10, new(domain.NewPageCursor(newestGroupB.CreatedAt, newestGroupB.ID)))
		require.NoError(t, err)
		require.Len(t, listedGroups, len(groups))
		for _, group := range listedGroups {
			assert.Equal(t, a.id, group.ProjectID)
		}
	})
}

func TestScopedWrites(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	a, b := newScopedTenant(t, ctx, q), newScopedTenant(t, ctx, q)
	envA, otherEnvA := newScopedEnvironment(t, ctx, q, a, nil), newScopedEnvironment(t, ctx, q, a, nil)
	groupA := newScopedGroup(t, ctx, q, a)
	jobA := newGroupedJob(t, ctx, q, a, groupA.ID)

	t.Run("DB-008 an update from another project changes nothing", func(t *testing.T) {
		err := q.UpdateEnvironment(ctx, b.project, &domain.Environment{ID: envA.ID, Name: "taken", Slug: "taken-" + newID()})
		require.ErrorIs(t, err, store.ErrEnvironmentNotFound)
		err = q.UpdateJobGroup(ctx, b.project, &domain.JobGroup{ID: groupA.ID, Name: "taken", Slug: "taken-" + newID()})
		require.ErrorIs(t, err, store.ErrJobGroupNotFound)
		require.ErrorIs(t, q.PauseJobsByGroup(ctx, b.project, groupA.ID), store.ErrJobGroupNotFound)

		env, err := q.GetEnvironment(ctx, a.project, envA.ID)
		require.NoError(t, err)
		assert.Equal(t, envA.Name, env.Name)
		group, err := q.GetJobGroup(ctx, a.project, groupA.ID)
		require.NoError(t, err)
		assert.Equal(t, groupA.Name, group.Name)
		assert.False(t, jobPaused(t, ctx, jobA.ID))
	})

	t.Run("DB-008 completing another project's idempotency key changes nothing", func(t *testing.T) {
		key := "key-" + newID()
		status, _, _, _, err := q.TryAcquireIdempotencyKey(ctx, a.project, key, "", time.Hour)
		require.NoError(t, err)
		require.Equal(t, store.IdempotencyAcquired, status)

		require.NoError(t, q.CompleteIdempotencyKey(ctx, b.project, key, http.StatusTeapot, nil, nil))

		status, _, _, _, err = q.TryAcquireIdempotencyKey(ctx, a.project, key, "", time.Hour)
		require.NoError(t, err)
		assert.Equal(t, store.IdempotencyPending, status)
	})

	t.Run("DB-009 a delete from another project leaves the row", func(t *testing.T) {
		require.ErrorIs(t, q.DeleteEnvironment(ctx, b.project, envA.ID), store.ErrEnvironmentNotFound)
		require.ErrorIs(t, q.DeleteJobGroup(ctx, b.project, groupA.ID), store.ErrJobGroupNotFound)

		_, err := q.GetEnvironment(ctx, a.project, envA.ID)
		require.NoError(t, err)
		listed, err := q.ListJobsByGroup(ctx, a.project, groupA.ID, 10, nil)
		require.NoError(t, err)
		require.Len(t, listed, 1, "the refused delete must not detach the group's jobs")
	})

	t.Run("DB-009 a delete from another environment leaves the row", func(t *testing.T) {
		err := q.DeleteEnvironment(ctx, environmentScope(t, a, envA.ID), otherEnvA.ID)
		require.ErrorIs(t, err, store.ErrEnvironmentNotFound)
		_, err = q.GetEnvironment(ctx, a.project, otherEnvA.ID)
		require.NoError(t, err)
	})

	t.Run("DB-009 another project's idempotency key is not deleted", func(t *testing.T) {
		key := "key-" + newID()
		_, _, _, _, err := q.TryAcquireIdempotencyKey(ctx, a.project, key, "", time.Hour)
		require.NoError(t, err)

		deleted, err := q.DeleteIdempotencyKey(ctx, b.project, key)
		require.NoError(t, err)
		assert.Zero(t, deleted)
		deleted, err = q.DeleteIdempotencyKey(ctx, a.project, key)
		require.NoError(t, err)
		assert.Equal(t, int64(1), deleted)
	})
}

func TestScopedInserts(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	a, b := newScopedTenant(t, ctx, q), newScopedTenant(t, ctx, q)

	t.Run("DB-010 an insert takes its project from the scope", func(t *testing.T) {
		env := newScopedEnvironment(t, ctx, q, a, nil)
		group := newScopedGroup(t, ctx, q, a)
		assert.Equal(t, a.id, env.ProjectID)
		assert.Equal(t, a.id, group.ProjectID)

		_, err := q.GetEnvironment(ctx, a.project, env.ID)
		require.NoError(t, err)
		_, err = q.GetJobGroup(ctx, a.project, group.ID)
		require.NoError(t, err)
		_, err = q.GetEnvironment(ctx, b.project, env.ID)
		require.ErrorIs(t, err, store.ErrEnvironmentNotFound)
		_, err = q.GetJobGroup(ctx, b.project, group.ID)
		require.ErrorIs(t, err, store.ErrJobGroupNotFound)
	})

	t.Run("DB-010 an insert stores the project and environment of the scope", func(t *testing.T) {
		staging := newScopedEnvironment(t, ctx, q, a, nil)
		connection := &domain.Connection{Provider: "github", ExternalAccountID: newID()}
		require.NoError(t, q.CreateConnection(ctx, environmentScope(t, a, staging.ID), connection,
			crypto.NewSecret([]byte("token"))))

		var projectID, environmentID string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT project_id, environment_id FROM connections WHERE id = $1`, connection.ID).
			Scan(&projectID, &environmentID))
		assert.Equal(t, a.id, projectID)
		assert.Equal(t, staging.ID, environmentID)

		_, err := q.GetConnection(ctx, a.project, connection.ID)
		require.NoError(t, err)
		_, err = q.GetConnection(ctx, b.project, connection.ID)
		require.ErrorIs(t, err, store.ErrConnectionNotFound)
	})

	t.Run("DB-011 a payload naming another project writes nothing", func(t *testing.T) {
		env := &domain.Environment{ProjectID: b.id, Name: "stray", Slug: "stray-" + newID()}
		require.ErrorIs(t, q.CreateEnvironment(ctx, a.project, env), store.ErrScopeMismatch)
		group := &domain.JobGroup{ProjectID: b.id, Name: "stray", Slug: "stray-" + newID()}
		require.ErrorIs(t, q.CreateJobGroup(ctx, a.project, group), store.ErrScopeMismatch)

		var rows int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT (SELECT COUNT(*) FROM environments WHERE slug = $1) + (SELECT COUNT(*) FROM job_groups WHERE slug = $2)`,
			env.Slug, group.Slug).Scan(&rows))
		assert.Zero(t, rows)
	})

	t.Run("DB-013 a zero scope writes nothing", func(t *testing.T) {
		group := &domain.JobGroup{ProjectID: a.id, Name: "unscoped", Slug: "unscoped-" + newID()}
		require.ErrorIs(t, q.CreateJobGroup(ctx, store.ProjectScope{}, group), store.ErrMissingScope)

		var rows int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM job_groups WHERE slug = $1`, group.Slug).Scan(&rows))
		assert.Zero(t, rows)
	})

	t.Run("DB-014 a project id shaped like SQL is invalid", func(t *testing.T) {
		newScopedEnvironment(t, ctx, q, a, nil)
		injected := scopedProject("' OR '1'='1")

		listed, err := q.ListEnvironments(ctx, injected, 10, nil)

		var invalid *domain.InvalidIDError
		require.ErrorAs(t, err, &invalid)
		assert.Empty(t, listed)
	})
}

func TestScopedChildrenAndJoins(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	q.SetSecretEncryptionKey(scopedTestEncryptionKey)
	a, b := newScopedTenant(t, ctx, q), newScopedTenant(t, ctx, q)

	parentA := newScopedEnvironment(t, ctx, q, a, map[string]string{"INHERITED": "from-a"})
	childA := &domain.Environment{Name: "child", Slug: "child-" + newID(), ParentID: parentA.ID, Variables: map[string]string{"OWN": "child"}}
	require.NoError(t, q.CreateEnvironment(ctx, a.project, childA))

	groupA := newScopedGroup(t, ctx, q, a)
	jobA := newGroupedJob(t, ctx, q, a, groupA.ID)
	mustCreateRun(t, ctx, q, jobA)

	t.Run("DB-015 child rows are not reachable from another project", func(t *testing.T) {
		listed, err := q.ListJobsByGroup(ctx, b.project, groupA.ID, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, listed)
		_, err = q.GetJobGroupStats(ctx, b.project, groupA.ID)
		require.ErrorIs(t, err, store.ErrJobGroupNotFound)
		_, err = q.GetResolvedEnvironmentVariables(ctx, b.project, childA.ID)
		require.ErrorIs(t, err, store.ErrEnvironmentNotFound)
	})

	t.Run("DB-016 a stray job or run of another project is left out of the group", func(t *testing.T) {
		strayJob := newGroupedJob(t, ctx, q, b, groupA.ID)
		mustCreateRun(t, ctx, q, strayJob)
		crossRun := baseRun(jobA, newID())
		crossRun.ProjectID = b.id
		require.ErrorIs(t, q.CreateRun(ctx, crossRun), store.ErrJobNotFound)

		// runs has no foreign keys, so the row the store refuses to write is
		// forged to prove the group queries also leave it out.
		strayRun := mustCreateRun(t, ctx, q, strayJob)
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET definition_id = $1 WHERE id = $2`, jobA.ID, strayRun.ID)
		require.NoError(t, err)

		listed, err := q.ListJobsByGroup(ctx, a.project, groupA.ID, 10, nil)
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Equal(t, jobA.ID, listed[0].ID)

		stats, err := q.GetJobGroupStats(ctx, a.project, groupA.ID)
		require.NoError(t, err)
		assert.Equal(t, map[string]int{string(domain.RunStateQueued): 1}, stats.RunCounts)

		require.NoError(t, q.PauseJobsByGroup(ctx, a.project, groupA.ID))
		assert.True(t, jobPaused(t, ctx, jobA.ID))
		assert.False(t, jobPaused(t, ctx, strayJob.ID))
	})

	t.Run("DB-016 a parent environment of another project is not inherited", func(t *testing.T) {
		parentB := newScopedEnvironment(t, ctx, q, b, map[string]string{"LEAKED": "from-b"})

		resolved, err := q.GetResolvedEnvironmentVariables(ctx, a.project, childA.ID)
		require.NoError(t, err)
		require.Equal(t, map[string]string{"INHERITED": "from-a", "OWN": "child"}, resolved)

		_, err = testDB.Pool.Exec(ctx, `UPDATE environments SET parent_environment_id = $2 WHERE id = $1`, childA.ID, parentB.ID)
		require.Error(t, err, "the foreign key holds a parent to its child's project")

		resolved, err = q.GetResolvedEnvironmentVariables(ctx, a.project, childA.ID)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"INHERITED": "from-a", "OWN": "child"}, resolved)
	})
}

func TestScopedOrganizationLists(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	a, other := newScopedTenant(t, ctx, q), newScopedTenant(t, ctx, q)
	second := scopedTenant{org: a.org, id: newID()}
	second.project = scopedProject(second.id)
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: second.id, OrgID: a.org, Name: "second"}))

	var wantJobs, wantRuns []string
	for _, owner := range []scopedTenant{a, second, other} {
		job := mustCreateJob(t, ctx, q, owner.id)
		run := mustCreateRun(t, ctx, q, job)
		if owner.org == a.org {
			wantJobs = append(wantJobs, job.ID)
			wantRuns = append(wantRuns, run.ID)
		}
	}

	t.Run("DB-020 organization lists hold only that organization's projects", func(t *testing.T) {
		org := scopedOrg(ctx, q, a.org)
		assert.ElementsMatch(t, []string{a.id, second.id}, org.ProjectIDs())

		jobs, err := q.ListJobsByOrg(ctx, org, 10, nil)
		require.NoError(t, err)
		gotJobs := make([]string, 0, len(jobs))
		for _, job := range jobs {
			gotJobs = append(gotJobs, job.ID)
		}
		assert.ElementsMatch(t, wantJobs, gotJobs)

		runs, err := q.ListRunsByOrg(ctx, org, 10, nil)
		require.NoError(t, err)
		gotRuns := make([]string, 0, len(runs))
		for _, run := range runs {
			gotRuns = append(gotRuns, run.ID)
		}
		assert.ElementsMatch(t, wantRuns, gotRuns)

		count, err := q.CountProjectsByOrg(ctx, org)
		require.NoError(t, err)
		assert.Equal(t, 2, count)
	})
}

func TestScopedSoftDeletedProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	a := newScopedTenant(t, ctx, q)
	env := newScopedEnvironment(t, ctx, q, a, nil)
	group := newScopedGroup(t, ctx, q, a)
	job := newGroupedJob(t, ctx, q, a, group.ID)
	run := mustCreateRun(t, ctx, q, job)
	require.ErrorIs(t, q.DeleteProject(ctx, a.project), store.ErrProjectActiveRuns)
	require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateQueued, domain.RunStateCanceled, nil))
	require.NoError(t, q.DeleteProject(ctx, a.project))

	t.Run("DB-021 scoped reads of a deleted project find nothing", func(t *testing.T) {
		_, err := q.GetProject(ctx, a.project)
		require.ErrorIs(t, err, store.ErrProjectNotFound)
		_, err = q.GetEnvironment(ctx, a.project, env.ID)
		require.ErrorIs(t, err, store.ErrEnvironmentNotFound)
		_, err = q.GetJobGroup(ctx, a.project, group.ID)
		require.ErrorIs(t, err, store.ErrJobGroupNotFound)

		envs, err := q.ListEnvironments(ctx, a.project, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, envs)
		groups, err := q.ListJobGroups(ctx, a.project, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, groups)
		jobs, err := q.ListJobsByGroup(ctx, a.project, group.ID, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, jobs)
	})

	t.Run("DB-021 organization lists leave a deleted project out", func(t *testing.T) {
		org := scopedOrg(ctx, q, a.org)
		assert.Empty(t, org.ProjectIDs())

		jobs, err := q.ListJobsByOrg(ctx, org, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, jobs)
		runs, err := q.ListRunsByOrg(ctx, org, 10, nil)
		require.NoError(t, err)
		assert.Empty(t, runs)
	})
}

func TestScopedAccessRowsByID(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	mine, other := newScopedTenant(t, ctx, q), newScopedTenant(t, ctx, q)

	role := &domain.ProjectRole{ProjectID: other.id, Name: "theirs", Permissions: []string{domain.ScopeJobsRead}}
	require.NoError(t, q.CreateProjectRole(ctx, role))
	resourcePolicy := &domain.ResourcePolicy{ProjectID: other.id, ResourceType: "job", ResourceID: newID(), UserID: "u", Actions: []string{domain.ScopeJobsRead}}
	require.NoError(t, q.CreateResourcePolicy(ctx, resourcePolicy))
	tagPolicy := &domain.TagPolicy{ProjectID: other.id, ResourceType: "job", UserID: "u", TagKey: "team", TagValue: "a", Actions: []string{domain.ScopeJobsRead}}
	require.NoError(t, q.CreateTagPolicy(ctx, tagPolicy))
	raw := "strait_" + newID()
	key := &domain.APIKey{ProjectID: other.id, Name: "theirs", KeyHash: crypto.HashAPIKey(raw), KeyPrefix: raw[:12], Scopes: []string{domain.ScopeJobsRead}}
	require.NoError(t, q.CreateAPIKey(ctx, key))

	t.Run("DB-019 a role of another project is not found and stays", func(t *testing.T) {
		_, err := q.GetProjectRole(ctx, mine.project, role.ID)
		require.ErrorIs(t, err, store.ErrRoleNotFound)
		edited := *role
		edited.Name = "taken"
		require.ErrorIs(t, q.UpdateProjectRole(ctx, mine.project, &edited), store.ErrRoleNotFound)
		require.ErrorIs(t, q.DeleteProjectRole(ctx, mine.project, role.ID), store.ErrRoleNotFound)

		stored, err := q.GetProjectRole(ctx, other.project, role.ID)
		require.NoError(t, err)
		assert.Equal(t, "theirs", stored.Name)
	})

	t.Run("DB-019 policies of another project are not found and stay", func(t *testing.T) {
		_, _, err := q.DeleteResourcePolicy(ctx, mine.id, resourcePolicy.ID)
		require.ErrorIs(t, err, store.ErrResourcePolicyNotFound)
		_, _, err = q.DeleteTagPolicy(ctx, mine.id, tagPolicy.ID)
		require.ErrorIs(t, err, store.ErrTagPolicyNotFound)

		_, _, err = q.DeleteResourcePolicy(ctx, other.id, resourcePolicy.ID)
		require.NoError(t, err)
		_, _, err = q.DeleteTagPolicy(ctx, other.id, tagPolicy.ID)
		require.NoError(t, err)
	})

	t.Run("DB-022 the hash lookup returns the row with its own project", func(t *testing.T) {
		found, err := q.GetAPIKeyByHash(ctx, crypto.HashAPIKey(raw))
		require.NoError(t, err)
		assert.Equal(t, other.id, found.ProjectID)
	})

	t.Run("DB-022 a key id from another project reads and revokes nothing", func(t *testing.T) {
		_, err := q.GetAPIKeyByID(ctx, mine.project, key.ID)
		require.ErrorIs(t, err, store.ErrAPIKeyNotFound)
		require.Error(t, q.RevokeAPIKey(ctx, mine.project, key.ID))

		stored, err := q.GetAPIKeyByID(ctx, other.project, key.ID)
		require.NoError(t, err)
		assert.Nil(t, stored.RevokedAt)
	})
}
