//go:build integration

package approvals_test

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// settled checks that the approval ended once: one state event, one final Record
// entry, and a wake unless it was canceled.
func settled(t *testing.T, a *approvals.Approval) string {
	t.Helper()
	end := state(t, a)
	require.NotEqual(t, approvals.StatePending, end)
	assert.Equal(t, []string{"approval.created", "approval.state_changed"}, announced(t, a))
	assert.Equal(t, []string{"approval.requested", "approval." + end}, recorded(t, a))
	want := 1
	if end == approvals.StateCanceled {
		want = 0
	}
	assert.Equal(t, want, wakes(t, a))
	want = 0
	if end == approvals.StateApproved || end == approvals.StateRejected {
		want = 1
	}
	assert.Equal(t, want, decisions(t, a))
	return end
}

func TestOneEndWins(t *testing.T) {
	const rounds = 15

	t.Run("APPR-027 APPR-014 24 people answer at once", func(t *testing.T) {
		w := newWorld(t)
		a := w.step(t, nil)
		var won, lost atomic.Int32
		group := tasks.New(t)
		for i := range 24 {
			answer := approve(a)
			if i%2 == 1 {
				answer = reject(a)
			}
			key := access.Actor{
				Kind: access.KindAPIKey, ID: fmt.Sprintf("apikey:%d", i), ProjectID: w.project, Scopes: []string{domain.PermissionPipelinesWrite},
			}
			group.Go(func() {
				switch _, err := w.s.Decide(t.Context(), w.scope, key, answer); {
				case err == nil:
					won.Add(1)
				case errors.Is(err, approvals.ErrAlreadyDecided):
					lost.Add(1)
				default:
					t.Errorf("decide: %v", err)
				}
			})
		}
		group.Wait()
		assert.Equal(t, int32(1), won.Load())
		assert.Equal(t, int32(23), lost.Load())
		settled(t, a)
	})

	t.Run("APPR-031 one person clicks twice at once", func(t *testing.T) {
		w := newWorld(t)
		for range rounds {
			a := w.step(t, nil)
			group := tasks.New(t)
			var fresh atomic.Int32
			for range 4 {
				group.Go(func() {
					got, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
					if assert.NoError(t, err) && !got.Repeated {
						fresh.Add(1)
					}
				})
			}
			group.Wait()
			assert.Equal(t, int32(1), fresh.Load())
			settled(t, a)
		}
	})

	t.Run("APPR-030 an answer against the end of the run", func(t *testing.T) {
		w := newWorld(t)
		for range rounds {
			a := w.step(t, nil)
			group := tasks.New(t)
			var decideErr error
			group.Go(func() { _, decideErr = w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a)) })
			group.Go(func() { assert.NoError(t, w.endRun(t.Context(), a.RunID)) })
			group.Wait()
			if settled(t, a) == approvals.StateApproved {
				require.NoError(t, decideErr)
			} else {
				require.ErrorIs(t, decideErr, approvals.ErrAlreadyDecided)
			}
		}
	})

	t.Run("APPR-030 APPR-039 an answer, the expiry and the end of the run", func(t *testing.T) {
		w := newWorld(t)
		for range rounds {
			a := w.step(t, func(r *approvals.StepRequest) { r.Timeout, r.TimeoutOutcome = time.Hour, approvals.TimeoutApprove })
			elapse(t, a.ID, time.Hour)
			group := tasks.New(t)
			group.Go(func() {
				_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), reject(a))
				if !errors.Is(err, approvals.ErrAlreadyDecided) && !errors.Is(err, approvals.ErrExpired) {
					t.Errorf("decide: %v", err)
				}
			})
			group.Go(func() { assert.NoError(t, w.endRun(t.Context(), a.RunID)) })
			group.Go(func() { assert.NoError(t, w.fire(t.Context(), a.ID)) })
			group.Wait()
			end := state(t, a)
			want := map[string]string{"approved": "approval.auto_approved", "canceled": "approval.canceled"}
			assert.Equal(t, []string{"approval.requested", want[end]}, recorded(t, a))
			assert.Equal(t, []string{"approval.created", "approval.state_changed"}, announced(t, a))
		}
	})
}

func TestRemovedWhileDeciding(t *testing.T) {
	tests := map[string]struct {
		remove string
		want   error
	}{
		"APPR-020 a person leaves the project": {`DELETE FROM project_member_roles WHERE project_id = $1 AND user_id = 'ana'`, access.ErrForbidden},
		"APPR-020 a role loses the permission": {`UPDATE project_roles SET permissions = '{}' WHERE project_id = $1`, access.ErrForbidden},
		"APPR-008 a person leaves the route":   {`UPDATE approval_routes SET approvers = '{bo}' WHERE project_id = $1`, approvals.ErrNotApprover},
	}
	for name, test := range tests {
		t.Run(name+" between the look and the write", func(t *testing.T) {
			w := newWorld(t)
			w.route(t, nil)
			a := w.action(t)
			w.onRuns(t, testRuns{q: w.q, lock: func() { execSQL(t, test.remove, w.project) }})
			_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
			require.ErrorIs(t, err, test.want)
			assert.Equal(t, approvals.StatePending, state(t, a))
			assert.Zero(t, wakes(t, a))
		})
	}

	for _, name := range []string{"APPR-020 a person leaves the project", "APPR-008 a person leaves the route"} {
		t.Run(name+" after the write, which the removal waits for", func(t *testing.T) {
			w := newWorld(t)
			w.route(t, nil)
			a := w.action(t)
			var removed error
			w.onRuns(t, testRuns{q: w.q, commit: func() error {
				_, removed = approvalsDB.Pool.Exec(t.Context(), `SET LOCAL lock_timeout = '200ms'; `+
					strings.ReplaceAll(tests[name].remove, "$1", "'"+w.project+"'"), pgx.QueryExecModeSimpleProtocol)
				return nil
			}})
			_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
			require.NoError(t, err)
			require.ErrorContains(t, removed, "lock timeout")
			settled(t, a)
		})
	}
}

// APPR-097: self approval is turned off after the look at the approval. The write reads the setting again, and a
// change that comes later waits for the answer.
func TestSelfApprovalTurnedOffWhileDeciding_APPR097(t *testing.T) {
	setup := func(t *testing.T) (*world, *approvals.Approval) {
		t.Helper()
		w := newWorld(t)
		w.route(t, nil)
		a, err := w.requestAction(t.Context(), approvals.ActionRequest{
			ActionID: newID(), RunID: w.run(t), Subject: approvals.Subject{RiskTier: "critical"}, RequestedBy: "apikey:1", OnBehalfOf: "ana",
		})
		require.NoError(t, err)
		require.NoError(t, approvals.SaveSettings(w.ctx(t), w.q, w.scope, approvals.Settings{AllowSelfApproval: true}))
		return w, a
	}
	const turnOff = `UPDATE approval_settings SET allow_self_approval = false WHERE project_id = `

	t.Run("APPR-097 before the write refuses the approval", func(t *testing.T) {
		w, a := setup(t)
		w.onRuns(t, testRuns{q: w.q, lock: func() { execSQL(t, turnOff+"$1", w.project) }})
		_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.ErrorIs(t, err, approvals.ErrNotApprover)
		assert.Equal(t, approvals.StatePending, state(t, a))
		assert.Zero(t, wakes(t, a))

		_, err = w.s.Decide(t.Context(), w.scope, w.user("ana"), reject(a))
		require.NoError(t, err, "a person may reject what they asked for")
	})

	t.Run("APPR-097 after the write waits for the answer", func(t *testing.T) {
		w, a := setup(t)
		var changed error
		w.onRuns(t, testRuns{q: w.q, commit: func() error {
			_, changed = approvalsDB.Pool.Exec(t.Context(), `SET LOCAL lock_timeout = '200ms'; `+turnOff+"'"+w.project+"'",
				pgx.QueryExecModeSimpleProtocol)
			return nil
		}})
		_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.NoError(t, err)
		require.ErrorContains(t, changed, "lock timeout")
		settled(t, a)
	})
}

// APPR-090: the time to answer passes after the look at the approval and before the write of the answer. The write
// checks the clock again, so nothing of the answer is kept, and the timer still ends the approval as expired.
func TestExpiresWhileDeciding(t *testing.T) {
	for _, answer := range []func(*approvals.Approval) approvals.Answer{approve, reject} {
		w := newWorld(t)
		a := w.step(t, func(r *approvals.StepRequest) { r.Timeout = time.Hour })
		t.Run("APPR-090 "+string(answer(a).Verdict), func(t *testing.T) {
			w.onRuns(t, testRuns{q: w.q, lock: sync.OnceFunc(func() { elapse(t, a.ID, time.Hour) })})
			_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), answer(a))
			require.ErrorIs(t, err, approvals.ErrExpired)
			assert.Equal(t, approvals.StatePending, state(t, a))
			assert.Zero(t, decisions(t, a))
			assert.Zero(t, wakes(t, a))
			assert.Equal(t, []string{approvals.ActionRequested}, recorded(t, a))

			require.NoError(t, w.fire(t.Context(), a.ID))
			assert.Equal(t, approvals.StateExpired, settled(t, a))
		})
	}
}
