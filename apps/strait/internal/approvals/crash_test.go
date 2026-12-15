//go:build crash

package approvals_test

import (
	"context"
	"log"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/approvals"
	"strait/internal/domain"
	"strait/internal/store"
)

// A crash child is this test binary run again against the same database. It does
// one thing to one approval and kills itself with SIGKILL at the named point, so
// nothing after the point runs, not even a deferred rollback.
const (
	crashChildEnv = "STRAIT_APPROVALS_CRASH_CHILD"
	crashPlanEnv  = "STRAIT_APPROVALS_CRASH_PLAN"

	killBeforeCommit = "before-commit"
	killAfterCommit  = "after-commit"
	killWhileWaiting = "waiting"
)

func kill() error {
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	select {}
}

func runCrashChild(url string) {
	ctx := context.Background()
	plan := strings.Split(os.Getenv(crashPlanEnv), " ")
	point, what, project, approvalID := plan[0], plan[1], plan[2], plan[3]
	pool, err := appPool(ctx, url, nil)
	if err != nil {
		log.Fatal(err)
	}
	q, err := newQueries(pool)
	if err != nil {
		log.Fatal(err)
	}
	w := &world{project: project, q: q, runs: testRuns{q: q}}
	if w.scope, err = store.NewProjectScope(project); err != nil {
		log.Fatal(err)
	}
	if point == killBeforeCommit {
		w.runs.commit = kill
	}
	if w.s, err = newService(q, w.runs); err != nil {
		log.Fatal(err)
	}
	a := &approvals.Approval{ID: approvalID}
	switch what {
	case "decide":
		_, err = w.s.Decide(ctx, w.scope, access.Actor{Kind: access.KindUser, ID: "ana", ProjectID: project}, approve(a))
	case "fire":
		err = w.fire(ctx, approvalID)
	case "wait":
	}
	if err != nil {
		log.Fatal(err)
	}
	_ = kill()
}

// crash runs a child to its kill point and checks that it died there.
func crash(t *testing.T, w *world, a *approvals.Approval, point, what string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0])
	cmd.Env = append(os.Environ(), crashChildEnv+"="+approvalsDB.ConnStr, crashPlanEnv+"="+strings.Join([]string{point, what, w.project, a.ID}, " "))
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", out)
	status, ok := exit.Sys().(syscall.WaitStatus)
	require.True(t, ok && status.Signal() == syscall.SIGKILL, "child ended with %v: %s", err, out)
	// The server ends the session of the dead child a moment later. Until then its
	// transaction may hold the run.
	require.Eventually(t, func() bool {
		var open int
		err := approvalsDB.Pool.QueryRow(t.Context(),
			`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state LIKE 'idle in transaction%'`).Scan(&open)
		return err == nil && open == 0
	}, 10*time.Second, 20*time.Millisecond)
}

func TestApprovalCrash(t *testing.T) {
	t.Run("APPR-034 killed before the decision commits", func(t *testing.T) {
		w := newWorld(t)
		w.channel(t, "")
		a := w.step(t, nil)
		crash(t, w, a, killBeforeCommit, "decide")
		assert.Equal(t, approvals.StatePending, state(t, a))
		assert.Zero(t, decisions(t, a))
		assert.Equal(t, []string{"approval.requested"}, noticed(t, a))
		assert.Zero(t, wakes(t, a))

		got, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.NoError(t, err)
		assert.False(t, got.Repeated)
		assert.Equal(t, []string{"approval.requested", "approval.approved"}, recorded(t, a))
		assert.Equal(t, 1, wakes(t, a))
	})

	t.Run("APPR-034 killed after the decision commits and before the notice goes out", func(t *testing.T) {
		w := newWorld(t)
		w.channel(t, "")
		a := w.step(t, nil)
		crash(t, w, a, killAfterCommit, "decide")
		assert.Equal(t, approvals.StateApproved, state(t, a))
		assert.Equal(t, 1, wakes(t, a))
		assert.Equal(t, "pending", scan[string](t, `SELECT status FROM notification_deliveries
			WHERE payload->>'approval_id' = $1 AND event_type = $2`, a.ID, domain.NotificationEventApprovalCompleted))

		// The caller never heard back, so it asks again.
		got, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
		require.NoError(t, err)
		assert.True(t, got.Repeated)
		assert.Equal(t, 1, decisions(t, a))
		assert.Equal(t, 1, wakes(t, a))
		assert.Equal(t, []string{"approval.requested", "approval.completed"}, noticed(t, a))
	})

	t.Run("APPR-035 an engine dies while an approval waits", func(t *testing.T) {
		w := newWorld(t)
		a := w.step(t, func(r *approvals.StepRequest) { r.Timeout = time.Hour })
		elapse(t, a.ID, time.Hour-time.Minute)
		left := scan[time.Time](t, `SELECT expires_at FROM approvals WHERE id = $1`, a.ID)
		crash(t, w, a, killWhileWaiting, "wait")
		require.NoError(t, w.fire(t.Context(), a.ID))
		assert.Equal(t, approvals.StatePending, state(t, a))
		assert.True(t, left.Equal(scan[time.Time](t, `SELECT fire_at FROM timers WHERE subject_id = $1`, a.ID)), "the time did not start again")

		elapse(t, a.ID, time.Minute)
		crash(t, w, a, killBeforeCommit, "fire")
		assert.Equal(t, approvals.StatePending, state(t, a))
		require.NoError(t, w.fire(t.Context(), a.ID))
		assert.Equal(t, approvals.StateExpired, state(t, a))
		assert.Equal(t, 1, wakes(t, a))
	})

	t.Run("APPR-036 an engine dies around an escalation", func(t *testing.T) {
		w := newWorld(t)
		channel := w.channel(t, "")
		w.route(t, func(r *approvals.Route) {
			r.ChannelIDs, r.EscalateTo, r.EscalateAfter = []string{channel}, []string{"cy"}, 30*time.Minute
		})
		a := w.action(t)
		elapse(t, a.ID, 30*time.Minute)
		crash(t, w, a, killBeforeCommit, "fire")
		assert.Equal(t, []string{"approval.requested"}, noticed(t, a))
		crash(t, w, a, killAfterCommit, "fire")
		require.NoError(t, w.fire(t.Context(), a.ID))
		assert.Equal(t, []string{"approval.requested", "approval.escalated"}, noticed(t, a))
		assert.Equal(t, []string{"approval.requested", "approval.escalated"}, recorded(t, a))
	})
}
