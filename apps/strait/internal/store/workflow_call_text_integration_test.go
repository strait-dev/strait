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
	"strait/internal/testutil/tracelog/wftrace"
)

// The error of a failed call quotes what the endpoint answered (workflows.ReadAnswer keeps up to 512 bytes of a
// body that is not 200). A NUL byte or a byte that is no UTF-8 in it made Postgres refuse the end of the call,
// so the run stayed running, its lease ran out, and the next call failed the same way: it never reached its
// dead letter. The end now drops those bytes from the text and is stored. The model ends a call that failed
// without saving a step as LeaseOut does: the attempt closes and the run is queued with one more empty call.
func TestConform_EndWorkflowCall_ErrorTextIsStorable(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	t.Run("PROTO-035 an answer with a NUL byte and a byte that is no UTF-8 still ends the call", func(t *testing.T) {
		run := mustLifecycleRun(t, ctx, newID(), "")
		rec := callTrace(t)
		mustClaimLifecycleRun(t, ctx, &run)
		rec.do("Claim", nil, claimed(1)...)

		due := time.Now().Add(time.Minute)
		got := endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{
			To: domain.RunStateQueued, NextAttempt: true, DueAt: &due,
			Error: "the endpoint answered 500: a\x00b\xffc",
		})
		rec.do("LeaseOut", nil, wftrace.Run("queued"), wftrace.Set("open", false))

		assert.Equal(t, domain.RunStateQueued, got.To)
		assert.Equal(t, domain.RunStateQueued, lifecycleState(t, ctx, run.id))
		var stored string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT error FROM runs WHERE id = $1`, run.id).Scan(&stored))
		assert.Equal(t, "the endpoint answered 500: abc", stored)
		rec.conform()
	})
}
