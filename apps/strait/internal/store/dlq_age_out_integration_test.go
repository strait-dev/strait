//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMaskOldDLQRows_MasksOnlyStale_RUNS143(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-dlq-age-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.
		Project{
		ID: projectID,

		OrgID: "org", Name: "p",
	}))

	job := baseJob(newID(), projectID)
	require.NoError(t, q.CreateJob(ctx,
		job))

	// Insert 3 DLQ rows: one old, one borderline, one fresh.
	ages := []time.Duration{48 * time.Hour, 26 * time.Hour, 1 * time.Hour}
	ids := make([]string, 0, len(ages))
	for _, age := range ages {
		id := newID()
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO runs (id, definition_id, project_id, state, failure_reason, attempt, triggered_by, created_at, finished_at)
			VALUES ($1, $2, $3, 'dead_letter', 'job_error', 1, 'manual', NOW(), NOW() - $4::interval)
		`, id, job.ID, projectID, age.String())
		require.NoError(t, err)

		ids = append(ids, id)
	}

	// Mask older than 24h.
	n, err := q.MaskOldDLQRows(ctx, 24*time.Hour, 100)
	require.NoError(t, err)
	assert.EqualValues(t, 2, n)

	// Masking stamps the run row and keeps it.
	for i, id := range ids {
		var masked bool
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT visible_until IS NOT NULL FROM runs WHERE id = $1`, id).Scan(&masked))
		assert.Equal(t, i < 2, masked, "run %d", i)
	}
}

func TestMaskOldDLQRows_MaskedRunLeavesDLQDepth(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("proj-dlq-age-depth"))
	run := baseRun(job, newID())
	run.Status = domain.RunStateRunning
	require.NoError(t, q.CreateRun(ctx, run))

	finishedAt := time.Now().UTC().Add(-48 * time.Hour).Truncate(time.Microsecond)
	require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateDeadLetter,
		map[string]any{"failure_reason": domain.FailureReasonJobError, "finished_at": finishedAt}))

	depth, err := q.DLQDepth(ctx, job.ProjectID, job.ID)
	require.NoError(t, err)
	require.Equal(t, 1, depth)

	masked, err := q.MaskOldDLQRows(ctx, 24*time.Hour, 100)
	require.NoError(t, err)
	require.EqualValues(t, 1, masked)

	depth, err = q.DLQDepth(ctx, job.ProjectID, job.ID)
	require.NoError(t, err)
	require.Equal(t, 0, depth)
}

func TestMaskOldDLQRows_Idempotent(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-dlq-idem-" + newID())
	_ = q.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org", Name: "p"})
	job := baseJob(newID(), projectID)
	_ = q.CreateJob(ctx, job)

	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO runs (id, definition_id, project_id, state, failure_reason, attempt, triggered_by, created_at, finished_at)
		VALUES ($1, $2, $3, 'dead_letter', 'job_error', 1, 'manual', NOW(), NOW() - INTERVAL '48 hours')
	`, newID(), job.ID, projectID)
	require.NoError(t, err)

	first, _ := q.MaskOldDLQRows(ctx, 24*time.Hour, 100)
	second, _ := q.MaskOldDLQRows(ctx, 24*time.Hour, 100)
	assert.False(t, first !=

		1 || second !=
		0)
}

func TestMaskOldDLQRows_RespectsLimit(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-dlq-limit-" + newID())
	_ = q.CreateProject(ctx, &domain.Project{ID: projectID, OrgID: "org", Name: "p"})
	job := baseJob(newID(), projectID)
	_ = q.CreateJob(ctx, job)

	for range 10 {
		_, _ = testDB.Pool.Exec(ctx, `
			INSERT INTO runs (id, definition_id, project_id, state, failure_reason, attempt, triggered_by, created_at, finished_at)
			VALUES ($1, $2, $3, 'dead_letter', 'job_error', 1, 'manual', NOW(), NOW() - INTERVAL '48 hours')
		`, newID(), job.ID, projectID)
	}

	first, _ := q.MaskOldDLQRows(ctx, 24*time.Hour, 3)
	assert.EqualValues(t, 3, first)

	second, _ := q.MaskOldDLQRows(ctx, 24*time.Hour, 3)
	assert.EqualValues(t, 3, second)
}
