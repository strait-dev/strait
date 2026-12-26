//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// WFL-102: a pause, resume or cancel of an ended run is ErrWorkflowRunFinal and the control names the state the run
// ended in, so the API can say it.
func TestConform_WFL102_AControlOfAnEndedRunNamesItsState(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &run)
	endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{To: domain.RunStateCompleted})

	pause, err := q.PauseWorkflowRun(ctx, run.scope(t), run.id)
	require.ErrorIs(t, err, store.ErrWorkflowRunFinal)
	assert.Equal(t, domain.RunStateCompleted, pause.From)
	resume, err := q.ResumeWorkflowRun(ctx, run.scope(t), run.id, nil)
	require.ErrorIs(t, err, store.ErrWorkflowRunFinal)
	assert.Equal(t, domain.RunStateCompleted, resume.From)
	cancel, err := q.CancelWorkflowRun(ctx, run.scope(t), run.id, "late", time.Now())
	require.ErrorIs(t, err, store.ErrWorkflowRunFinal)
	assert.Equal(t, domain.RunStateCompleted, cancel.From)
	assert.Equal(t, domain.RunStateCompleted, lifecycleState(t, ctx, run.id))
}
