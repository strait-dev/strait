//go:build crash

//nolint:paralleltest // a crash test kills a child engine on a database it shares, and fires every due timer of it, so they run one at a time
package workflows_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
	"strait/internal/workflows"
)

// A crash child is this test binary run again on TestBranchCrashChild against the same database. It decides one
// group of one run and kills itself with SIGKILL at the named point, so nothing after it runs, not even a deferred
// rollback. A decision is one transaction: the kill before its commit leaves nothing, the kill after it leaves all.
const (
	branchCrashURLEnv  = "STRAIT_BRANCH_CRASH_URL"
	branchCrashPlanEnv = "STRAIT_BRANCH_CRASH_PLAN"

	killBeforeCommit = "before-commit"
	killAfterCommit  = "after-commit"
)

func TestBranchCrashChild(t *testing.T) {
	url := os.Getenv(branchCrashURLEnv)
	if url == "" {
		t.Skip("runs only as the child of a crash test")
	}
	ctx := context.Background()
	plan := strings.Fields(os.Getenv(branchCrashPlanEnv))
	point, what, project, run := plan[0], plan[1], plan[2], plan[3]
	pool, err := pgxpool.New(ctx, url)
	require.NoError(t, err)
	q := store.New(pool)
	saveOf := func(steps ...store.WorkflowStepWrite) []store.WorkflowSave {
		return []store.WorkflowSave{{RunID: run, ProjectID: project, Attempt: 1, Claim: 1, Met: -1, MaxSteps: 1000, Steps: steps}}
	}
	if what == "all" {
		// Three branches of five save and commit; the fourth dies with its save.
		for i := range 3 {
			_, err := q.SaveWorkflowSteps(ctx, saveOf(branchStep(i)))
			require.NoError(t, err)
		}
	}
	err = q.WithTx(ctx, func(ctx context.Context, tx store.DBTX) error {
		if _, err := tx.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR NO KEY UPDATE`, run); err != nil {
			return err
		}
		switch what {
		case "race":
			if _, err := store.New(tx).SaveWorkflowSteps(ctx, saveOf(
				decision("race", "fastest", store.StepStateCompleted, "eu", `"eu"`, ""))); err != nil {
				return err
			}
		case "all":
			if _, err := store.New(tx).SaveWorkflowSteps(ctx, saveOf(branchStep(3))); err != nil {
				return err
			}
		default:
			return fmt.Errorf("no plan %q", what)
		}
		if point == killBeforeCommit {
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {}
		}
		return nil
	})
	require.NoError(t, err)
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	select {}
}

// branchStep is the step fetch of branch i of the all pages, with its own result.
func branchStep(i int) store.WorkflowStepWrite {
	w := write(workflows.ChildBranch("", "pages", 0, strconv.Itoa(i)), "fetch", 0, "run", store.StepStateCompleted)
	w.Result = json.RawMessage(strconv.Itoa(i))
	return w
}

// crashChild runs a child to its kill point and checks that it died there.
func crashChild(t *testing.T, b *branchDB, run, point, what string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestBranchCrashChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), branchCrashURLEnv+"="+b.url,
		branchCrashPlanEnv+"="+strings.Join([]string{point, what, b.project, run}, " "))
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", out)
	status, ok := exit.Sys().(syscall.WaitStatus)
	require.True(t, ok && status.Signal() == syscall.SIGKILL, "child ended with %v: %s", err, out)
	// The server ends the session of the dead child a moment later. Until then its transaction may hold the run.
	require.Eventually(t, func() bool {
		var open int
		err := b.pool.QueryRow(t.Context(),
			`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state LIKE 'idle in transaction%'`).Scan(&open)
		return err == nil && open == 0
	}, 10*time.Second, 20*time.Millisecond)
}

func TestBranchCrash(t *testing.T) {
	b := newBranchDB(t)
	raceKey := domain.StepKey("", "fastest", 0)

	t.Run("WFL-143 killed while the first branch saves the race: exactly one winner is saved", func(t *testing.T) {
		for _, point := range []string{killBeforeCommit, killAfterCommit} {
			run := b.run(t)
			us := b.wait(t, run, "fastest:0:us", "nap", "sleep")
			eu := b.wait(t, run, "fastest:0:eu", "nap", "sleep")
			crashChild(t, b, run, point, "race")
			// The database keeps the race as the kill left it: the child's call and its save are steps the
			// test cannot see. A winner it saved was answered to its code.
			race := newRaceTrace()
			left := b.rows(t, run)[raceKey].DecidedBy
			if left != "" {
				race.told(t, left)
			}
			race.see(t, left)

			saved := b.save(t, run, decision("race", "fastest", store.StepStateCompleted, "us", `"us"`, ""))
			rows := b.rows(t, run)
			race.choose(t, "us", rows[raceKey].DecidedBy, saved[0].DecidedBy)
			race.conform(t, 3)
			winner, loser := "us", eu
			if point == killAfterCommit {
				winner, loser = "eu", us
				assert.False(t, saved[0].Fresh, point)
			} else {
				assert.True(t, saved[0].Fresh, point)
			}
			assert.Equal(t, winner, rows[raceKey].DecidedBy, point)
			assert.Equal(t, winner, saved[0].DecidedBy, point)
			assert.Equal(t, store.StepStateFailed, rows[loser].State, "%s: the loser's wait is closed", point)
		}
	})

	t.Run("WFL-136 3 of 5 branches saved, then a kill: only the 2 missing ones are saved anew", func(t *testing.T) {
		run := b.run(t)
		// Branch i is item i-1 of specs/workflowall: row is the saved step of each branch, twice a saved result
		// that a later save replaced.
		rows := func(n int, done ...int) wftrace.Change {
			return wftrace.Set("row", func() map[string]any {
				m := make(map[string]any, n)
				for i := 1; i <= n; i++ {
					m[strconv.Itoa(i)] = "none"
				}
				for _, i := range done {
					m[strconv.Itoa(i+1)] = "completed"
				}
				return m
			}())
		}
		all := wftrace.New(wftrace.Vars{}, rows(5), wftrace.Set("twice", false))
		crashChild(t, b, run, killBeforeCommit, "all")
		require.Len(t, b.rows(t, run), 3)
		// A call reached and saved three branches, then died with its fourth save.
		require.NoError(t, all.See(rows(5, 0, 1, 2)))

		steps := make([]store.WorkflowStepWrite, 5)
		for i := range steps {
			steps[i] = branchStep(i)
			steps[i].Result = json.RawMessage(strconv.Itoa(10 + i))
		}
		saved := b.save(t, run, steps...)
		for i, s := range saved {
			assert.Equal(t, i >= 3, s.Fresh, "branch %d", i)
			if i < 3 {
				assert.JSONEq(t, strconv.Itoa(i), string(s.Result), "branch %d keeps its saved result", i)
			}
		}
		assert.Len(t, b.rows(t, run), 5)
		kept := true
		for i, s := range saved {
			kept = kept && (i >= 3 || string(s.Result) == strconv.Itoa(i))
		}
		// The next call reaches the five branches and saves the two that had no row.
		require.NoError(t, all.See(rows(5, 0, 1, 2, 3, 4), wftrace.Set("twice", !kept)))
		conformAll(t, all, allShape(t, 5), 8)
	})
}
