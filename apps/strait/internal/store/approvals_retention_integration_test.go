//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// ACT-097: the approvals of a run go with it, with their decisions, whichever way the run is deleted,
// and those of other runs stay.
func TestApprovalsAreDeletedWithTheirRun_ACT097(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-approvals-retention"))
	pipeline := &domain.Pipeline{
		ID: newID(), ProjectID: job.ProjectID, Name: "approved", Slug: "approved-" + newID(), Enabled: true, Version: 1,
	}
	require.NoError(t, q.CreatePipeline(ctx, pipeline))

	// decided gives a run two approvals with a decision each.
	decided := func(runID string) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, `
			WITH a AS (
				INSERT INTO approvals (project_id, run_id, pipeline_step_run_id, approvers, state, reason_code, decided_at)
				SELECT $1::uuid, $2::uuid, uuidv7(), '{u}', 'approved', 'ok', now() FROM generate_series(1, 2)
				RETURNING project_id, id
			)
			INSERT INTO approval_decisions (project_id, approval_id, decided_by, decided_by_type, decision, reason_code, channel)
			SELECT project_id, id, 'u', 'user', 'approve', 'ok', 'dashboard' FROM a`, job.ProjectID, runID)
		require.NoError(t, err)
	}
	left := func() (approvals, decisions int) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM approvals), (SELECT count(*) FROM approval_decisions)`).Scan(&approvals, &decisions))
		return approvals, decisions
	}
	finishedJobRun := func(age time.Duration) *domain.JobRun {
		run := baseRun(job, newID())
		run.Status = domain.RunStateCompleted
		finished := time.Now().Add(-age)
		run.FinishedAt = &finished
		require.NoError(t, q.CreateRun(ctx, run))
		return run
	}
	finishedPipelineRun := func(age time.Duration) {
		run := &domain.PipelineRun{
			ID: newID(), PipelineID: pipeline.ID, ProjectID: job.ProjectID, Status: domain.WfStatusCompleted, TriggeredBy: domain.TriggerManual,
		}
		require.NoError(t, q.CreatePipelineRun(ctx, run))
		_, err := testDB.Pool.Exec(ctx, `UPDATE pipeline_runs SET finished_at = $2 WHERE id = $1`, run.ID, time.Now().Add(-age))
		require.NoError(t, err)
		decided(run.ID)
	}
	const old, recent = 40 * 24 * time.Hour, time.Hour
	for _, age := range []time.Duration{old, recent} {
		decided(finishedJobRun(age).ID)
		finishedPipelineRun(age)
	}

	for _, step := range []struct {
		name string
		run  func() error
		left int
	}{
		{"nothing is deleted yet", func() error { return nil }, 8},
		{"retention of runs", func() error {
			_, err := retainFor(ctx, q, job.ProjectID, 30*24*time.Hour)
			return err
		}, 6},
		{"retention of pipeline runs", func() error {
			deleted, err := q.DeleteRetainedPipelineRuns(ctx, scopedProject(job.ProjectID), time.Now().Add(-30*24*time.Hour), 100)
			assert.EqualValues(t, 1, deleted)
			return err
		}, 4},
		{"delete of the job", func() error { return q.DeleteJob(ctx, scopedProject(job.ProjectID), job.ID) }, 2},
		{"delete of the pipeline", func() error { return q.DeletePipeline(ctx, pipeline.ID) }, 0},
	} {
		require.NoError(t, step.run(), step.name)
		approvals, decisions := left()
		assert.Equal(t, step.left, approvals, "%s: approvals", step.name)
		assert.Equal(t, step.left, decisions, "%s: decisions", step.name)
	}
}
