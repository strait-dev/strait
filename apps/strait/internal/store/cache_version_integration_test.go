//go:build integration

package store_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCacheVersion_SchemaCoversStrongAndStatusTables(t *testing.T) {
	ctx := t.Context()

	tables := []string{
		"api_keys",
		"project_roles",
		"project_member_roles",
		"resource_policies",
		"tag_policies",
		"project_settings",
		"jobs",
		"job_dependencies",
		"workflow_runs",
		"workflow_step_runs",
	}
	for _, table := range tables {
		var nullable, columnDefault string
		err := testDB.Pool.QueryRow(ctx, `
			SELECT is_nullable, column_default
			FROM information_schema.columns
			WHERE table_schema = 'public'
			  AND table_name = $1
			  AND column_name = 'cache_version'
		`, table).Scan(&nullable, &columnDefault)
		require.NoError(t, err)
		require.Equal(t, "NO",
			nullable,
		)
		require.True(t, strings.Contains(
			columnDefault,
			"1",
		))

		var triggerCount int
		require.NoError(t, testDB.
			Pool.QueryRow(ctx,
			`
			SELECT COUNT(*)
			FROM pg_trigger
			WHERE tgrelid = $1::regclass
			  AND tgname = 'cache_version_bump'
			  AND NOT tgisinternal
		`,

			table).Scan(&triggerCount))
		require.EqualValues(t, 1, triggerCount)

	}
}

func TestCacheVersion_DefaultsBumpsAndRollback(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)

	job := baseJob(newID(), testutil.ID("project-cache-version"))
	require.NoError(t, q.CreateJob(ctx,
		job))

	assertCacheVersion(t, ctx, "jobs", job.ID, 1)

	run := &domain.JobRun{
		ID:        newID(),
		JobID:     job.ID,
		ProjectID: job.ProjectID,
		Status:    domain.RunStateQueued,
	}
	require.NoError(t, q.CreateRun(ctx,
		run))

	queuedVersion := runCacheVersion(t, ctx, q, run.ID)
	require.NoError(t, q.UpdateRunStatus(ctx, run.
		ID, domain.
		RunStateQueued,

		domain.RunStateRunning,

		map[string]any{}))

	require.Greater(t, runCacheVersion(t, ctx, q, run.ID), queuedVersion)

	if _, err := testDB.Pool.Exec(
		ctx,
		`UPDATE jobs SET description = 'cache-version-bumped' WHERE id = $1`,
		job.ID,
	); err != nil {
		require.Failf(t, "test failure",

			"update job: %v", err)
	}
	assertCacheVersion(t, ctx, "jobs", job.ID, 2)

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)

	if _, err := tx.Exec(ctx, `UPDATE jobs SET description = 'rolled-back' WHERE id = $1`, job.ID); err != nil {
		_ = tx.Rollback(ctx)
		require.Failf(t, "test failure",

			"tx update job: %v", err)
	}
	require.NoError(t, tx.Rollback(ctx))

	assertCacheVersion(t, ctx, "jobs", job.ID, 2)
}

func TestCacheVersion_RunStatusReadReturnsCacheVersion(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)

	job := baseJob(newID(), testutil.ID("project-cache-version-status-read"))
	require.NoError(t, q.CreateJob(ctx,
		job))

	run := &domain.JobRun{
		ID:        newID(),
		JobID:     job.ID,
		ProjectID: job.ProjectID,
		Status:    domain.RunStateQueued,
	}
	require.NoError(t, q.CreateRun(ctx,
		run))
	_, initialVersion, err := q.GetRunWithCacheVersion(ctx, run.ID)
	require.NoError(t, err)

	require.NoError(t, q.UpdateRunStatus(ctx, run.
		ID, domain.
		RunStateQueued,

		domain.RunStateRunning,

		map[string]any{}))

	got, version, err := q.GetRunWithCacheVersion(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, got.CacheVersion, version)
	require.Greater(t, version, initialVersion)
	require.Equal(t, domain.
		RunStateRunning,
		got.
			Status,
	)

}

func TestCacheVersion_ProjectQuotaRoundTripAndBump(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("project-cache-version-quota-" + newID())
	if _, err := testDB.Pool.Exec(ctx, `
		INSERT INTO project_settings (project_id, max_queued_runs)
		VALUES ($1, $2)
	`, projectID, 10); err != nil {
		require.Failf(t, "test failure",

			"insert project quota: %v", err)
	}

	quota, err := q.GetProjectQuota(ctx, scopedProject(projectID))
	require.NoError(t, err)
	require.NotNil(t, quota)
	require.EqualValues(t, 1, quota.
		CacheVersion,
	)

	if _, err := testDB.Pool.Exec(ctx, `
		UPDATE project_settings SET max_queued_runs = $2 WHERE project_id = $1
	`, projectID, 20); err != nil {
		require.Failf(t, "test failure",

			"update project quota: %v", err)
	}

	quota, err = q.GetProjectQuota(ctx, scopedProject(projectID))
	require.NoError(t, err)
	require.NotNil(t, quota)
	require.EqualValues(t, 2, quota.
		CacheVersion,
	)

}

func TestCacheNamespaceVersion_BumpEnsureAndRollback(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)

	cacheKey := "project-1:user-1"

	version, err := q.EnsureCacheNamespaceVersion(ctx, "permission", cacheKey)
	require.NoError(t, err)
	require.EqualValues(t, 1, version)

	version, err = q.BumpCacheNamespaceVersion(ctx, "permission", cacheKey)
	require.NoError(t, err)
	require.EqualValues(t, 2, version)

	errRollback := q.WithTxQueries(ctx, func(tx *store.Queries) error {
		if _, err := tx.BumpCacheNamespaceVersion(ctx, "permission", cacheKey); err != nil {
			return err
		}
		return fmt.Errorf("force rollback")
	})
	require.NotNil(t, errRollback)

	version, err = q.GetCacheNamespaceVersion(ctx, "permission", cacheKey)
	require.NoError(t, err)
	require.EqualValues(t, 2, version)

}

// The permission cache keys an entry by project and user joined with a NUL
// byte. Postgres refuses NUL in text, so the namespace table needs a stored
// form of the key that it accepts and that two different keys never share.
func TestCacheNamespaceVersion_KeyWithNULByte(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)

	t.Run("CACHE-NS-1 the permission key bumps and reads back", func(t *testing.T) {
		key := "project-1\x00user-1"

		version, err := q.EnsureCacheNamespaceVersion(ctx, "permission", key)
		require.NoError(t, err)
		require.EqualValues(t, 1, version)

		version, err = q.BumpCacheNamespaceVersion(ctx, "permission", key)
		require.NoError(t, err)
		require.EqualValues(t, 2, version)

		version, err = q.GetCacheNamespaceVersion(ctx, "permission", key)
		require.NoError(t, err)
		require.EqualValues(t, 2, version)
	})

	t.Run("CACHE-NS-2 keys that differ only around the NUL byte stay apart", func(t *testing.T) {
		keys := []string{"a\x00b", "a\\0b", "a:b", "a\x1fb", "a\\x00b", "a\x00\x00b"}
		for i, key := range keys {
			for n := 0; n <= i; n++ {
				_, err := q.BumpCacheNamespaceVersion(ctx, "permission", key)
				require.NoError(t, err)
			}
		}
		for i, key := range keys {
			version, err := q.GetCacheNamespaceVersion(ctx, "permission", key)
			require.NoError(t, err)
			assert.EqualValues(t, i+1, version, "key %q", key)
		}
	})

	t.Run("CACHE-NS-3 a bump rolled back with its transaction leaves the version", func(t *testing.T) {
		key := "project-2\x00user-2"
		_, err := q.BumpCacheNamespaceVersion(ctx, "permission", key)
		require.NoError(t, err)

		errRollback := q.WithTxQueries(ctx, func(tx *store.Queries) error {
			if _, err := tx.BumpCacheNamespaceVersion(ctx, "permission", key); err != nil {
				return err
			}
			return fmt.Errorf("force rollback")
		})
		require.Error(t, errRollback)

		version, err := q.GetCacheNamespaceVersion(ctx, "permission", key)
		require.NoError(t, err)
		assert.EqualValues(t, 1, version)
	})
}

func TestCacheVersion_JobDependencyRoundTripAndBump(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)

	job := baseJob(newID(), testutil.ID("project-cache-version-job-deps"))
	require.NoError(t, q.CreateJob(ctx,
		job))

	dependencyJob := baseJob(newID(), job.ProjectID)
	require.NoError(t, q.CreateJob(ctx,
		dependencyJob,
	))

	dep := &domain.JobDependency{
		JobID:          job.ID,
		DependsOnJobID: dependencyJob.ID,
		Condition:      "completed",
	}
	require.NoError(t, q.CreateJobDependency(ctx,
		dep))
	require.EqualValues(t, 2, dep.
		CacheVersion,
	)

	listVersion, err := q.GetJobDependencyListVersion(ctx, job.ID)
	require.NoError(t, err)
	require.EqualValues(t, 2, listVersion)

	got, err := q.GetJobDependency(ctx, scopedProject(job.ProjectID), dep.ID)
	require.NoError(t, err)
	require.EqualValues(t, 1, got.
		CacheVersion,
	)

	if _, err := testDB.Pool.Exec(ctx, `
		UPDATE job_dependencies SET condition = 'failed' WHERE id = $1
	`, dep.ID); err != nil {
		require.Failf(t, "test failure",

			"update job dependency: %v", err)
	}

	got, err = q.GetJobDependency(ctx, scopedProject(job.ProjectID), dep.ID)
	require.NoError(t, err)
	require.EqualValues(t, 2, got.
		CacheVersion,
	)

	deps, err := q.ListJobDependencies(ctx, job.ID, 100, nil)
	require.NoError(t, err)
	require.Len(t, deps, 1)
	require.EqualValues(t, 2, deps[0].CacheVersion)

	dependents, err := q.ListDependentsByDependencyJob(ctx, dependencyJob.ID)
	require.NoError(t, err)
	require.Len(t, dependents,

		1)
	require.EqualValues(t, 2, dependents[0].
		CacheVersion,
	)
	require.NoError(t, q.DeleteJobDependency(ctx, scopedProject(job.ProjectID),
		dep.ID,
	))

	listVersion, err = q.GetJobDependencyListVersion(ctx, job.ID)
	require.NoError(t, err)
	require.EqualValues(t, 3, listVersion)

	deps, err = q.ListJobDependencies(ctx, job.ID, 100, nil)
	require.NoError(t, err)
	require.Len(t, deps, 0)

}

func TestCacheVersion_ConcurrentUpdatesProduceMonotonicVersion(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)

	job := baseJob(newID(), testutil.ID("project-cache-version-concurrent"))
	require.NoError(t, q.CreateJob(ctx,
		job))

	const updates = 8
	errs := make(chan error, updates)
	var wg sync.WaitGroup
	for i := range updates {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := testDB.Pool.Exec(ctx,
				`UPDATE jobs SET description = COALESCE(description, '') || $2 WHERE id = $1`,
				job.ID,
				fmt.Sprintf("-%d", i),
			)
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)

	}
	assertCacheVersion(t, ctx, "jobs", job.ID, 1+updates)
}

func assertCacheVersion(t *testing.T, ctx context.Context, table, id string, want int64) {
	t.Helper()
	var got int64
	query := fmt.Sprintf("SELECT cache_version FROM %s WHERE id = $1", table)
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		query,
		id).Scan(&got))
	require.Equal(t, want,
		got,
	)

}

func runCacheVersion(t *testing.T, ctx context.Context, q *store.Queries, runID string) int64 {
	t.Helper()
	_, version, err := q.GetRunWithCacheVersion(ctx, runID)
	require.NoError(t, err)
	return version
}

// A run's version orders two reads of it, so every move must raise it.
func TestCacheVersion_RunVersionGrowsWithEveryMove(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-cache-version-append"))
	run := baseRun(job, newID())
	require.NoError(t, q.CreateRun(ctx, run))

	previous := runCacheVersion(t, ctx, q, run.ID)
	for i := range 3 {
		from := domain.RunStateQueued
		to := domain.RunStateRunning
		if i%2 == 1 {
			from, to = domain.RunStateRunning, domain.RunStateQueued
		}
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, from, to, map[string]any{"started_at": nil}))

		version := runCacheVersion(t, ctx, q, run.ID)
		require.Greater(t, version, previous)
		previous = version
	}
}
