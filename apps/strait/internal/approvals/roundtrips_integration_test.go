//go:build integration

package approvals_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestDecideRoundTrips(t *testing.T) {
	trips := &testutil.RoundTrips{ScopedOnly: true}
	w := newTracedWorld(t, trips)
	w.route(t, nil)
	// The server's queries join the transaction a request carries.
	pool, err := appPool(t.Context(), approvalsDB.ConnStr, trips)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	scoped := store.NewScopedPool(pool, pool, false)
	routed := store.NewWithContextRouting(scoped)
	key, err := store.DeriveAuditSigningKey("approvals-test-secret")
	require.NoError(t, err)
	routed.SetAuditSigningKey(key)
	inRequest, err := newService(routed, testRuns{q: routed})
	require.NoError(t, err)
	// The waker of the fake costs the one round trip every owner of runs needs.
	count := func(decide func(ctx context.Context)) int64 {
		trips.Reset()
		decide(trips.Scope(w.ctx(t)))
		return trips.Count()
	}
	warm := w.action(t)
	_, err = w.s.Decide(w.ctx(t), w.scope, w.user("ana"), approve(warm))
	require.NoError(t, err)

	t.Run("APPR-010 an answer in the transaction of a request", func(t *testing.T) {
		a := w.action(t)
		n := count(func(ctx context.Context) {
			tx, err := store.BeginRequestTx(ctx, scoped, w.project)
			require.NoError(t, err)
			_, err = inRequest.Decide(store.ContextWithTx(ctx, tx), w.scope, w.user("ana"), approve(a))
			require.NoError(t, err)
			require.NoError(t, tx.Commit(ctx))
		})
		// The look with BEGIN, the lock of the run, the answer with the lock of the
		// rights, the wake, the end of the Record, its signing key, and the rest with
		// the commit.
		assert.LessOrEqual(t, n, int64(7))
		assert.Equal(t, approvals.StateApproved, state(t, a))
	})

	t.Run("APPR-010 an answer in a transaction of its own", func(t *testing.T) {
		a := w.action(t)
		n := count(func(ctx context.Context) {
			_, err := w.s.Decide(ctx, w.scope, w.user("ana"), approve(a))
			require.NoError(t, err)
		})
		assert.LessOrEqual(t, n, int64(15))
		assert.Equal(t, approvals.StateApproved, state(t, a))
	})
}
