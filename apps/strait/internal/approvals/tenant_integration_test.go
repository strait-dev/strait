//go:build integration

package approvals_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/store"
)

func TestTenant(t *testing.T) {
	t.Run("APPR-021 an approval of another project is not found", func(t *testing.T) {
		mine, theirs := newWorld(t), newWorld(t)
		a := theirs.step(t, nil)
		before := scan[int](t, `SELECT count(*) FROM record_entries WHERE project_id IN ($1, $2)`, mine.project, theirs.project)

		_, foreign := mine.s.Decide(t.Context(), mine.scope, mine.user("root"), approve(a))
		_, missing := mine.s.Decide(t.Context(), mine.scope, mine.user("root"), approve(&approvals.Approval{ID: newID()}))
		require.ErrorIs(t, foreign, approvals.ErrApprovalNotFound)
		assert.Equal(t, missing, foreign)
		assert.NotErrorIs(t, foreign, approvals.ErrNotApprover)
		assert.Equal(t, approvals.StatePending, state(t, a))
		assert.Equal(t, before, scan[int](t, `SELECT count(*) FROM record_entries WHERE project_id IN ($1, $2)`, mine.project, theirs.project))

		_, err := mine.s.Decide(t.Context(), theirs.scope, mine.user("root"), approve(a))
		require.ErrorIs(t, err, access.ErrForbidden)
		waiting, err := mine.inbox(t, "root", 0, "")
		require.NoError(t, err)
		assert.Empty(t, waiting)
	})

	t.Run("APPR-021 a key of another environment does not find it", func(t *testing.T) {
		w := newWorld(t)
		env := newID()
		a := w.step(t, func(r *approvals.StepRequest) { r.EnvironmentID = env })
		key := access.Actor{Kind: access.KindAPIKey, ID: "apikey:1", ProjectID: w.project, EnvironmentID: newID(), Scopes: []string{domain.PermissionPipelinesWrite}}
		_, err := w.s.Decide(t.Context(), w.scope, key, approve(a))
		require.ErrorIs(t, err, approvals.ErrApprovalNotFound)
		key.EnvironmentID = env
		_, err = w.s.Decide(t.Context(), w.scope, key, approve(a))
		require.NoError(t, err)
	})

	t.Run("APPR-021 ending the runs of one project leaves the others", func(t *testing.T) {
		mine, theirs := newWorld(t), newWorld(t)
		a := theirs.step(t, nil)
		entries, err := mine.s.CancelRuns(mine.ctx(t), mine.q, mine.scope, []string{a.RunID})
		require.NoError(t, err)
		assert.Empty(t, entries)
		assert.Equal(t, approvals.StatePending, state(t, a))
	})

	t.Run("APPR-021 row level security hides every table", func(t *testing.T) {
		mine, theirs := newWorld(t), newWorld(t)
		theirs.route(t, nil)
		a := theirs.action(t)
		_, err := theirs.s.Decide(t.Context(), theirs.scope, theirs.user("ana"), approve(a))
		require.NoError(t, err)
		require.NoError(t, approvals.SaveSettings(theirs.ctx(t), theirs.q, theirs.scope, approvals.Settings{AllowSelfApproval: true}))

		for _, table := range []string{"approvals", "approval_decisions", "approval_routes", "approval_settings"} {
			for _, w := range []*world{mine, theirs} {
				var n int
				require.NoError(t, w.q.RunInTx(w.ctx(t), func(ctx context.Context, _ *store.Queries) error {
					tx, _ := store.TxFromContext(ctx)
					return tx.QueryRow(ctx, `SELECT count(*) FROM `+table).Scan(&n)
				}))
				want := 0
				if w == theirs {
					want = 1
				}
				assert.Equal(t, want, n, table)
			}
		}
	})

	t.Run("APPR-021 one firing ends approvals of two projects, each in its own Record", func(t *testing.T) {
		one, two := newWorld(t), newWorld(t)
		a := one.step(t, func(r *approvals.StepRequest) { r.Timeout = time.Hour })
		b := two.step(t, func(r *approvals.StepRequest) { r.Timeout = time.Hour })
		elapse(t, a.ID, time.Hour)
		elapse(t, b.ID, time.Hour)
		require.NoError(t, one.fire(t.Context(), a.ID, b.ID))
		for w, approval := range map[*world]*approvals.Approval{one: a, two: b} {
			assert.Equal(t, approvals.StateExpired, state(t, approval))
			assert.Equal(t, 1, wakes(t, approval))
			assert.Equal(t, w.project, scan[string](t,
				`SELECT project_id::text FROM record_entries WHERE subject_id = $1 AND action = 'approval.expired'`, approval.ID))
		}
	})
}
