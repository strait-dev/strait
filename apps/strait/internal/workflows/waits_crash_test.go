//go:build crash

//nolint:paralleltest // a crash test kills a child engine on a database it shares, and fires every due timer of it, so they run one at a time
package workflows_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
)

// A wait crash child is this test binary run again on TestWaitCrashChild against the same database: an engine
// process that does one thing to a waiting run and dies by SIGKILL, so nothing after the kill runs, not even a
// deferred rollback. It records what it committed to the recording the test started, and the test, the next
// engine, goes on from the last line the killed process wrote (wftrace.Resume).
const (
	waitCrashURLEnv  = "STRAIT_WAIT_CRASH_URL"
	waitCrashPlanEnv = "STRAIT_WAIT_CRASH_PLAN"
)

// The plans of a crash child.
const (
	// planEventThenDie stores an event for the run's wait, records it when asked, and dies in the batch that
	// matches it, before the commit.
	planEventThenDie = "event-then-die"
	// planOpenInvokeThenDie opens the invoke of the run, records it, and dies in the batch that starts its
	// child, before the commit.
	planOpenInvokeThenDie = "open-invoke-then-die"
	// planFireThenDie fires every due timer of workflow waits, commits, and dies before it does anything else.
	planFireThenDie = "fire-then-die"
)

func TestWaitCrashChild(t *testing.T) {
	url := os.Getenv(waitCrashURLEnv)
	if url == "" {
		t.Skip("runs only as the child of a crash test")
	}
	plan := strings.Fields(os.Getenv(waitCrashPlanEnv))
	what, project, run, trace, key, record := plan[0], plan[1], plan[2], plan[3], plan[4], plan[5] == "record"
	s := connectSelectDB(t, url, project)
	rec, err := wftrace.Resume(trace, wftrace.Vars{})
	require.NoError(t, err)
	switch what {
	case planEventThenDie:
		s.send(t, key, `{"by":"failover"}`)
		if record {
			require.NoError(t, rec.Record("EventCommit", []any{1}, wftrace.Set("log", []any{1})))
		}
		s.fire(t) // armed at timers.wait_before_commit: the process dies in it
	case planOpenInvokeThenDie:
		saved := s.open(t, run, 0, invokeStep(s))
		require.Equal(t, store.StepStateWaiting, saved.State)
		require.NoError(t, rec.Record("OpenCommit", nil, wftrace.Wait("1", "open")))
		s.fire(t) // armed at timers.wait_before_commit: the child is inserted and the process dies before the commit
	case planFireThenDie:
		s.fire(t)
	default:
		t.Fatalf("no plan %q", what)
	}
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	select {}
}

// connectSelectDB is the database of a crash test, as its child process reaches it.
func connectSelectDB(t *testing.T, url, project string) *selectDB {
	t.Helper()
	pool, err := pgxpool.New(t.Context(), url)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	s := &selectDB{pool: pool, url: url, q: store.New(pool), project: project}
	require.NoError(t, pool.QueryRow(t.Context(),
		`SELECT slug FROM jobs WHERE project_id = $1 ORDER BY created_at LIMIT 1`, project).Scan(&s.jobSlug))
	return s
}

func invokeStep(s *selectDB) store.WorkflowWaitStep {
	spec := s.childBranch()
	spec.Label = ""
	return store.WorkflowWaitStep{
		Key: domain.StepKey("", "mail", 0), Name: "mail", Type: string(domain.StepTypeInvoke),
		Waits: []store.WorkflowWaitSpec{spec},
	}
}

// crashWaitChild runs a child to its kill and checks that it died by SIGKILL. armed names the crash point the
// child dies at, or is empty for a child that kills itself at the end of its plan.
func crashWaitChild(t *testing.T, s *selectDB, armed crashpoint.Point, plan ...string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWaitCrashChild$", "-test.count=1")
	cmd.Env = append(os.Environ(), waitCrashURLEnv+"="+s.url, waitCrashPlanEnv+"="+strings.Join(plan, " "))
	if armed != "" {
		cmd.Env = append(cmd.Env, crashpoint.EnvVar+"="+string(armed)+"=1")
	}
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	require.ErrorAs(t, err, &exit, "%s", out)
	status, ok := exit.Sys().(syscall.WaitStatus)
	require.True(t, ok && status.Signal() == syscall.SIGKILL, "child ended with %v: %s", err, out)
	if armed != "" {
		require.Contains(t, string(out), crashpoint.HitMarker+string(armed), "the child died at its crash point")
	}
	// The server ends the session of the dead child a moment later. Until then its transaction may hold rows.
	require.Eventually(t, func() bool {
		var open int
		err := s.pool.QueryRow(t.Context(),
			`SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state LIKE 'idle in transaction%'`).Scan(&open)
		return err == nil && open == 0
	}, 10*time.Second, 20*time.Millisecond)
}

// suspend ends the call of a run that is blocked on its waits: the run waits, and a save of the old claim is
// refused (design 8, item 14).
func suspend(t *testing.T, s *selectDB, run string) {
	t.Helper()
	results, err := s.q.MoveRuns(store.PlatformContext(t.Context(), store.PlatformScheduler), []store.RunMove{{
		RunID: run, From: domain.RunStateRunning, To: domain.RunStateWaiting, Claim: 1,
	}})
	require.NoError(t, err)
	require.NoError(t, results[0])
}

func runState(t *testing.T, s *selectDB, run string) string {
	t.Helper()
	var state string
	require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT state FROM runs WHERE id = $1`, run).Scan(&state))
	return state
}

func TestWaitCrash(t *testing.T) {
	s := newSelectDB(t, "workflows-wait-crash")

	t.Run("DUR-025 WFL-087 the engine dies while the run waits and the event comes: the next engine wakes the run once", func(t *testing.T) {
		key := "failover-" + strconv.FormatInt(time.Now().UnixNano(), 10)
		shape := waitShape{kind: []string{"event"}, dur: []string{"Never"}, after: []string{"{}"}}
		trace := filepath.Join(t.TempDir(), "run.jsonl")
		rec, err := shape.create(trace)
		require.NoError(t, err)
		run := s.run(t)
		require.NoError(t, rec.Record("Create", nil, wftrace.Set("created", true)))
		require.NoError(t, rec.Record("Claim", nil, wftrace.Run("running")))
		saved := s.open(t, run, 0, store.WorkflowWaitStep{
			Key: domain.StepKey("", "approval", 0), Name: "approval", Type: string(domain.StepTypeWaitForEvent),
			Waits: []store.WorkflowWaitSpec{{Kind: store.WorkflowWaitEvent, EventKey: key}},
		})
		require.Equal(t, store.StepStateWaiting, saved.State)
		require.NoError(t, rec.Record("OpenCommit", nil, wftrace.Wait("1", "open")))
		suspend(t, s, run)
		require.NoError(t, rec.Record("Suspend", nil, wftrace.Run("waiting")))
		require.NoError(t, rec.Close())

		crashWaitChild(t, s, crashpoint.WaitTimersBeforeCommit, planEventThenDie, s.project, run, trace, key, "record")
		assert.Equal(t, string(domain.RunStateWaiting), runState(t, s, run), "the killed match left nothing")
		var stored int
		require.NoError(t, s.pool.QueryRow(t.Context(),
			`SELECT count(*) FROM events WHERE project_id = $1 AND event_key = $2`, s.project, key).Scan(&stored))
		assert.Equal(t, 1, stored, "the event the dead engine took is stored")

		rec, err = wftrace.Resume(trace, wftrace.Vars{})
		require.NoError(t, err)
		defer func() { assert.NoError(t, rec.Close()) }()
		s.fire(t)
		assert.Equal(t, string(domain.RunStateQueued), runState(t, s, run), "the next engine wakes the run")
		require.NoError(t, rec.Record("Match", []any{1}, wftrace.Wait("1", "event"), wftrace.SetKey("got", "1", 1),
			wftrace.Run("queued")))
		var queuedAt time.Time
		require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT queued_at FROM runs WHERE id = $1`, run).Scan(&queuedAt))

		s.fire(t)
		assert.Equal(t, string(domain.RunStateQueued), runState(t, s, run))
		var again time.Time
		require.NoError(t, s.pool.QueryRow(t.Context(), `SELECT queued_at FROM runs WHERE id = $1`, run).Scan(&again))
		assert.Equal(t, queuedAt, again, "the run is woken once")
		row := s.decisionOf(t, run, "approval")
		assert.Equal(t, store.StepStateCompleted, row.State)
		assert.JSONEq(t, `{"by":"failover"}`, string(row.Result))
		require.NoError(t, rec.See())
		shape.conform(t, rec)
	})

	t.Run("WFL-093 a kill after the child is inserted, and one after its start commits: one child, found by its wait", func(t *testing.T) {
		shape := waitShape{kind: []string{"child"}, dur: []string{"Never"}, after: []string{"{}"}}
		trace := filepath.Join(t.TempDir(), "run.jsonl")
		rec, err := shape.create(trace)
		require.NoError(t, err)
		run := s.run(t)
		require.NoError(t, rec.Record("Create", nil, wftrace.Set("created", true)))
		require.NoError(t, rec.Record("Claim", nil, wftrace.Run("running")))
		require.NoError(t, rec.Close())

		// Killed with the child inserted and not committed: nothing of the start stays.
		crashWaitChild(t, s, crashpoint.WaitTimersBeforeCommit, planOpenInvokeThenDie, s.project, run, trace, "-", "record")
		children := func() []string {
			rows, err := s.pool.Query(t.Context(), `SELECT id::text FROM runs WHERE parent_run_id = $1`, run)
			require.NoError(t, err)
			defer rows.Close()
			var ids []string
			for rows.Next() {
				var id string
				require.NoError(t, rows.Scan(&id))
				ids = append(ids, id)
			}
			require.NoError(t, rows.Err())
			return ids
		}
		assert.Empty(t, children(), "the start died before its commit")
		var fixed string
		require.NoError(t, s.pool.QueryRow(t.Context(),
			`SELECT child_run_id::text FROM workflow_run_waits WHERE run_id = $1`, run).Scan(&fixed))

		// Killed after the start committed: the child stays, under the id its wait fixed.
		crashWaitChild(t, s, "", planFireThenDie, s.project, run, trace, "-", "-")
		require.Equal(t, []string{fixed}, children())

		// The start runs again, as after a kill that lost which timers were applied, and the call replays.
		_, err = s.pool.Exec(t.Context(), `
			INSERT INTO timers (kind, subject_id, project_id, fire_at)
			SELECT 'workflow_invoke', id::text, project_id, now() FROM workflow_run_waits WHERE run_id = $1`, run)
		require.NoError(t, err)
		s.fire(t)
		replay := s.open(t, run, -1, invokeStep(s))
		assert.False(t, replay.Fresh, "the replay reads the saved row")
		assert.Equal(t, fixed, replay.ChildRunID, "the replay finds the same child")
		assert.Equal(t, []string{fixed}, children(), "the child is not created twice")

		rec, err = wftrace.Resume(trace, wftrace.Vars{})
		require.NoError(t, err)
		defer func() { assert.NoError(t, rec.Close()) }()
		require.NoError(t, rec.See())
		s.finishChild(t, run, domain.RunStateCompleted, `{"mailed":true}`)
		s.fire(t)
		row := s.decisionOf(t, run, "mail")
		assert.Equal(t, store.StepStateCompleted, row.State)
		assert.JSONEq(t, `{"mailed":true}`, string(row.Result))
		require.NoError(t, rec.Record("Tell", []any{1}, wftrace.Wait("1", "done")))
		shape.conform(t, rec)
	})

	t.Run("WFL-120 the engine dies after it chose the winner and before the commit: one winner is saved after restart", func(t *testing.T) {
		key := "tie-" + strconv.FormatInt(time.Now().UnixNano(), 10)
		branches := selectBranches{labelApproved, labelTimeout}
		trace := filepath.Join(t.TempDir(), "run.jsonl")
		rec, err := branches.recorder(trace)
		require.NoError(t, err)
		calls := &selectCall{t: t, rec: rec}
		run := s.run(t)
		calls.call()
		require.Equal(t, store.StepStateWaiting, s.open(t, run, 0, selectStep(eventBranch(key), timeoutBranch())).State)
		calls.suspend()
		require.NoError(t, rec.Close())
		s.due(t, run)

		// The child stores the event and dies in the batch that decides the select, both branches due. The event
		// is no step of this model, so the child records nothing.
		crashWaitChild(t, s, crashpoint.WaitTimersBeforeCommit, planEventThenDie, s.project, run, trace, key, "-")
		assert.Equal(t, store.StepStateWaiting, s.decision(t, run).State, "no winner was saved")

		calls.rec, err = wftrace.Resume(trace, wftrace.Vars{})
		require.NoError(t, err)
		defer func() { assert.NoError(t, calls.rec.Close()) }()
		s.fire(t)
		row := s.decision(t, run)
		require.Contains(t, []string{labelApproved, labelTimeout}, row.DecidedBy)
		states := s.waitStates(t, run)
		assert.Equal(t, store.WorkflowWaitCanceled, states[otherLabel(branches, row.DecidedBy)], "one winner: %v", states)
		s.fire(t)
		assert.Equal(t, row, s.decision(t, run), "saved once")
		calls.call()
		calls.chosen(branches.of(row.DecidedBy))
		conformSelect(t, calls.rec, len(branches))
	})

	t.Run("WFL-121 the engine dies after the winner is saved: the restart uses it and decides nothing new", func(t *testing.T) {
		key := "saved-" + strconv.FormatInt(time.Now().UnixNano(), 10)
		branches := selectBranches{labelApproved, labelTimeout}
		trace := filepath.Join(t.TempDir(), "run.jsonl")
		rec, err := branches.recorder(trace)
		require.NoError(t, err)
		calls := &selectCall{t: t, rec: rec}
		run := s.run(t)
		calls.call()
		require.Equal(t, store.StepStateWaiting, s.open(t, run, 0, selectStep(eventBranch(key), timeoutBranch())).State)
		calls.suspend()
		require.NoError(t, rec.Close())
		s.send(t, key, `{"by":"before"}`)

		crashWaitChild(t, s, "", planFireThenDie, s.project, run, trace, key, "-")
		saved := s.decision(t, run)
		require.Equal(t, labelApproved, saved.DecidedBy, "the dead engine saved the winner")

		// The save of the winner closed the loser's wait in its own transaction (specs/workflowselect rule 3,
		// WorkflowWaitBrokenOpenLosers), so the dead engine left no open wait; the timer of the closed wait is
		// still there and fires after the restart.
		assert.Equal(t, store.WorkflowWaitCanceled, s.waitStates(t, run)[labelTimeout], "the loser closed with the winner")
		calls.rec, err = wftrace.Resume(trace, wftrace.Vars{})
		require.NoError(t, err)
		defer func() { assert.NoError(t, calls.rec.Close()) }()
		s.dueIn(t, run, store.WorkflowWaitCanceled)
		s.fire(t)
		assert.Equal(t, saved, s.decision(t, run), "the timeout that fires after the restart changes nothing")
		require.NoError(t, calls.rec.See())
		calls.call()
		again := s.open(t, run, -1, selectStep(eventBranch(key), timeoutBranch()))
		assert.False(t, again.Fresh)
		assert.Equal(t, labelApproved, again.DecidedBy)
		calls.chosen(branches.of(labelApproved))
		conformSelect(t, calls.rec, len(branches))
	})
}
