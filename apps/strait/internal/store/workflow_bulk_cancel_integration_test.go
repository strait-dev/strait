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

// A bulk cancel moves runs as jobs: it would end a workflow run without the call that holds it hearing of it. Both
// bulk cancels leave a workflow run alone; its own route cancels it.
func TestBulkCancelsLeaveWorkflowRuns(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	run := mustLifecycleRun(t, ctx, newID(), "")
	scope := run.scope(t)

	results, err := q.BulkCancelRunsScoped(ctx, scope, []string{run.id}, time.Now(), "canceled by user (bulk)")
	require.NoError(t, err)
	for _, result := range results {
		assert.False(t, result.Canceled, "a bulk cancel by id does not cancel a workflow run")
	}
	assert.Equal(t, domain.RunStateQueued, lifecycleState(t, ctx, run.id))

	canceled, err := q.BulkCancelByFilterScoped(ctx, scope, store.BulkCancelFilter{}, time.Now(), "canceled by user (bulk)")
	require.NoError(t, err)
	assert.NotContains(t, canceled, run.id, "a bulk cancel of every run does not cancel a workflow run")
	assert.Equal(t, domain.RunStateQueued, lifecycleState(t, ctx, run.id))
}
