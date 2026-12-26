package workers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

type withdrawFunc func(ctx context.Context) error

func (f withdrawFunc) WithdrawCall(ctx context.Context, _ store.ProjectScope, _ string, _ int64, _ store.CallVia) error {
	return f(ctx)
}

// A database that went silent must not hold the slot of a run whose call was never sent.
func TestWithdrawCall_WRK251_OutlivesItsCallerButHasAnEnd(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	asked := false
	withdrawCall(ctx, withdrawFunc(func(ctx context.Context) error {
		asked = true
		require.NoError(t, ctx.Err(), "a caller that stopped does not stop the withdrawal")
		deadline, ok := ctx.Deadline()
		require.True(t, ok, "the withdrawal has no time limit")
		assert.WithinDuration(t, time.Now().Add(closeTaskTimeout), deadline, time.Second)
		return nil
	}), &domain.JobRun{ID: "run-1", ProjectID: "project-1"})
	assert.True(t, asked)
}
