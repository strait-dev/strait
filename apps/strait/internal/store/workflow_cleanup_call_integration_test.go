//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
	"strait/internal/workflows"
)

// A cleanup call reads its parent's journal page by page and saves its cleanups, and nothing else: a save of a step
// of the parent, as a replay that ran on past the parent's journal would send, is refused and changes no row
// (specs/workflowcleanup, NoNewStep).
func TestConform_CleanupCallSavesNoNewStep(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &run)
	rec := cleanupTrace(t)
	charged := saveLifecycleStep(t, ctx, q, run, store.WorkflowStepWrite{Name: "charge", Type: "run", State: "completed"})
	require.Equal(t, store.WorkflowSaved, charged.Verdict)
	rec.see()
	registerCleanups(t, ctx, q, run, rec, 1)

	endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{To: domain.RunStateCompleted})
	cleanup, ok := readCleanupOf(t, ctx, run.id)
	require.True(t, ok)
	rec.do("Complete", nil, wftrace.Run("completed"), wftrace.Set("open", false), wftrace.Set("clean", "scheduled"))
	cleanupRun := lifecycleRun{id: cleanup.id, project: run.project}
	releaseCleanupRun(t, ctx, &cleanupRun, rec)

	saver := workflows.NewSaver(q)
	caller := workflows.Caller{RunID: cleanupRun.id, ProjectID: run.project, Attempt: 1, Claim: cleanupRun.claim, Cleanup: true}

	// The parent's journal, one page after another.
	first, err := saver.ReadParentSteps(ctx, caller, "")
	require.NoError(t, err)
	require.Len(t, first.Steps, 2)
	assert.Empty(t, first.Next)
	var lowest uuid.UUID
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT step_key FROM workflow_run_steps WHERE run_id = $1 ORDER BY step_key LIMIT 1`, run.id).Scan(&lowest))
	rest, err := saver.ReadParentSteps(ctx, caller, workflows.KeyText(lowest))
	require.NoError(t, err)
	require.Len(t, rest.Steps, 1, "the page after the first row")
	assert.Equal(t, first.Steps[1], rest.Steps[0])
	_, err = saver.ReadParentSteps(ctx, workflows.Caller{RunID: run.id, ProjectID: run.project, Claim: run.claim}, "")
	var refusal *workflows.ProtocolError
	require.True(t, errors.As(err, &refusal), "a call that is no cleanup call does not read a parent")
	assert.Equal(t, workflows.CodeForbidden, refusal.Code)

	// A step of the parent is not saved in the cleanup run.
	_, err = saver.Save(ctx, caller, &workflows.SaveRequest{Steps: []workflows.StepWrite{
		{Name: "ship", Type: string(domain.StepTypeRun), State: workflows.StepCompleted, Result: []byte(`1`)},
	}})
	require.True(t, errors.As(err, &refusal))
	assert.Equal(t, workflows.CodeBadRequest, refusal.Code)
	var rows int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, cleanupRun.id).Scan(&rows))
	assert.Zero(t, rows, "the refused save wrote nothing")
	rec.see()

	// The cleanup itself is saved.
	reply, err := saver.Save(ctx, caller, &workflows.SaveRequest{Steps: []workflows.StepWrite{
		{Name: "release", Type: string(domain.StepTypeCleanup), State: workflows.StepCompleted},
	}})
	require.NoError(t, err)
	require.Len(t, reply.Saved, 1)
	assert.True(t, reply.Saved[0].Fresh)
	rec.do("EndOne", []any{true}, wftrace.Set("over", []any{1}))
	rec.conform()
}
