//go:build integration

package scheduler

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Workers that fire at once never fire the same schedule twice, and the projects
// they fire for stay under their queued quota, though each worker counts and
// inserts in a transaction of its own.
func TestTRIG025_ShardedLeaderFiresEveryScheduleOnceAndKeepsEveryProjectUnderItsQuota(t *testing.T) {
	ctx := context.Background()
	const (
		projects       = 8
		jobsPerProject = 40
		quota          = 15
		quotaProjects  = 4
	)
	f := newTrigCronFixture(t, ctx)

	projectIDs := append(make([]string, 0, 1+(projects-1)), f.job.ProjectID)
	for range projects - 1 {
		project := &domain.Project{
			ID:    testutil.ID("cron-shard-" + uuid.Must(uuid.NewV7()).String()),
			OrgID: "org-" + uuid.Must(uuid.NewV7()).String(),
			Name:  "cron shard",
		}
		require.NoError(t, f.st.CreateProject(ctx, project))
		projectIDs = append(projectIDs, project.ID)
	}
	for _, projectID := range projectIDs {
		for range jobsPerProject {
			f.addJob(t, ctx, func(job *domain.Job) { job.ProjectID = projectID })
		}
	}
	// The fixture's own job stays in the first project.
	for _, projectID := range projectIDs[:quotaProjects] {
		_, err := f.pool.Exec(ctx, `
			INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, $2)
			ON CONFLICT (project_id) DO UPDATE SET max_queued_runs = EXCLUDED.max_queued_runs`, projectID, quota)
		require.NoError(t, err)
	}
	f.makeAllDue(t, ctx)

	cs := f.scheduler(ctx, f.pq, time.Now()).WithFireWorkers(4)
	cs.batchSize = 25
	behind, err := cs.fireDueShards(ctx, time.Now().Add(time.Minute))
	require.NoError(t, err)
	assert.False(t, behind)

	scheduled := f.count(t, ctx, `SELECT count(*) FROM jobs WHERE cron <> ''`)
	assert.Equal(t, projects*jobsPerProject+1, scheduled)
	assert.Zero(t, f.count(t, ctx, `SELECT count(*) FROM schedules WHERE next_fire_at <= now()`), "nothing is left due")
	assert.Zero(t, f.count(t, ctx, `SELECT count(*) FROM (SELECT definition_id FROM runs GROUP BY definition_id HAVING count(*) > 1) d`),
		"a schedule fired twice")
	assert.Equal(t, scheduled, f.count(t, ctx, `
		SELECT count(*) FROM idempotency_keys k
		JOIN jobs j ON k.key LIKE 'schedule:' || j.id || ':%'
		WHERE j.cron <> '' AND j.project_id = ANY($1)`, projectIDs),
		"every fire time is decided once, with a run or without")
	for _, projectID := range projectIDs[:quotaProjects] {
		assert.Equal(t, quota, f.count(t, ctx, `SELECT count(*) FROM runs WHERE project_id = $1 AND state = 'queued'`, projectID),
			"a project at its quota fills it and no more")
	}
	for _, projectID := range projectIDs[quotaProjects:] {
		assert.GreaterOrEqual(t, f.count(t, ctx, `SELECT count(*) FROM runs WHERE project_id = $1 AND state = 'queued'`, projectID), jobsPerProject)
	}
}
