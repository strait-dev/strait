//go:build crash

package crash

import (
	"context"
	"fmt"
	"maps"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

const (
	// gatewayRounds is how many kills, or partitions, each gateway scenario runs.
	gatewayRounds = 20
	// answerRace is the window in which a worker's answer and the kill of a process meet.
	answerRace = 40 * time.Millisecond
	// claimPatience is how long an engine leaves a task with a gateway that does not take it
	// (internal/workers). The lease of the worker on that gateway runs for 90 s.
	claimPatience = 5 * time.Second
	// routeView is longer than an engine trusts its last read of which worker is on which gateway
	// (internal/workers).
	routeView = 300 * time.Millisecond
)

// roomyGateways is GatewayProcesses with room for the streams of every gateway a scenario kills. A
// stream keeps its place in the limit of its API key, 100 when not set, for up to 20 s after its
// gateway died, so without it a scenario that kills quickly refuses its own workers.
func roomyGateways(n int) (planes []ProcessSpec, grpcAddrs []string, err error) {
	specs, addrs, err := GatewayProcesses(n)
	for _, spec := range specs {
		if spec.Mode == ModeGateway {
			spec.Env["USAGE_LIMITS"] = `{"default":{"workers_per_key":1000}}`
		}
	}
	return specs, addrs, err
}

// quickAnswerGateways is roomyGateways with less of a wait for an answer whose engine died. An engine
// applies one once it is WORKER_HEARTBEAT_TIMEOUT old, so with the default times such a run ends 30 to
// 40 s after the kill.
func quickAnswerGateways(n int) (planes []ProcessSpec, grpcAddrs []string, err error) {
	specs, addrs, err := roomyGateways(n)
	for i := range specs {
		if specs[i].Env == nil {
			specs[i].Env = map[string]string{}
		}
		specs[i].Env["WORKER_HEARTBEAT_TIMEOUT"] = "3s"
		specs[i].Env["WORKER_DISCONNECT_SWEEP_INTERVAL"] = "1s"
	}
	return specs, addrs, err
}

// killClock draws the random moments of a scenario's kills.
type killClock struct{ rng *rand.Rand }

// newKillClock seeds the moments from STRAIT_CRASH_SEED, or anew for every run, and logs the seed.
func newKillClock(t *testing.T) killClock {
	t.Helper()
	seed := SeedFromEnv(t, uint64(time.Now().UnixNano()))
	t.Logf("%s=%d", SeedEnv, seed)
	return killClock{rng: rand.New(rand.NewPCG(seed, seed^secondSeedMix))}
}

// upTo returns a random duration under d.
func (c killClock) upTo(d time.Duration) time.Duration { return time.Duration(c.rng.Int64N(int64(d))) }

// triggerRuns triggers n runs of the worker job and returns their ids by trigger key.
func (g gatewayStack) triggerRuns(ctx context.Context, t *testing.T, prefix string, n int) map[string]string {
	t.Helper()
	runs := make(map[string]string, n)
	for i := range n {
		key := fmt.Sprintf("%s-%d", prefix, i)
		runID, err := g.TriggerRun(ctx, g.jobID, key)
		require.NoError(t, err)
		runs[key] = runID
	}
	return runs
}

// requireCompleted waits until every run completed.
func (g gatewayStack) requireCompleted(ctx context.Context, t *testing.T, runs map[string]string) {
	t.Helper()
	for key, runID := range runs {
		wctx, cancel := context.WithTimeout(ctx, recoveryBound)
		status, err := g.WaitRunStatus(wctx, runID, isTerminal)
		cancel()
		require.NoError(t, err, "run %s\n%s", key, g.DescribeDatabase(ctx, runID))
		require.Equal(t, domain.RunStateCompleted, status, "run %s", key)
	}
}

// retire stops the workers and waits until the database says they are gone. Their gateways have to
// live: the row of a worker that went down with its gateway keeps its lease.
func (g gatewayStack) retire(ctx context.Context, t *testing.T, workers ...*WorkerClient) {
	t.Helper()
	ids := make([]string, 0, len(workers))
	for _, w := range workers {
		w.Stop()
		ids = append(ids, w.cfg.WorkerID)
	}
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var active int
		assert.NoError(c, g.DB.QueryRow(ctx, `
			SELECT count(*) FROM workers WHERE project_id = $1 AND id = ANY ($2) AND status = 'active'`, g.ProjectID(), ids).Scan(&active))
		assert.Zero(c, active, "stopped workers are still in service")
	}, recoveryBound, 20*time.Millisecond)
}

// waitNewTasks waits until the worker got n tasks after the first seen ones.
func waitNewTasks(ctx context.Context, t *testing.T, w *WorkerClient, seen, n int) []Task {
	t.Helper()
	wctx, cancel := context.WithTimeout(ctx, recoveryBound)
	defer cancel()
	tasks, err := w.WaitTasks(wctx, seen+n)
	require.NoError(t, err)
	return tasks[seen:]
}

// taskRow is a row of worker_tasks, the record of one offer of an attempt to a worker.
type taskRow struct {
	RunID   string
	Attempt int
	// Gateway is the process the engine addressed, by the name it had in that life.
	Gateway   string
	Assigned  time.Time
	Worker    string
	Status    domain.WorkerTaskStatus
	Delivered *time.Time
	// Answer is the status the stored answer has, nil without one.
	Answer *string
}

// taskRows returns the tasks of the runs, oldest first.
func (g gatewayStack) taskRows(ctx context.Context, runs map[string]string) ([]taskRow, error) {
	rows, err := g.DB.Query(ctx, `
		SELECT run_id::text, attempt, COALESCE(gateway_id, ''), assigned_at, worker_id, status, delivered_at, result_status
		FROM worker_tasks WHERE run_id = ANY ($1::uuid[]) ORDER BY assigned_at`, runIDsOf(runs))
	if err != nil {
		return nil, fmt.Errorf("read worker tasks: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[taskRow])
}

func runIDsOf(runs map[string]string) []string {
	ids := make([]string, 0, len(runs))
	for _, runID := range runs {
		ids = append(ids, runID)
	}
	return ids
}

// attemptsOf returns the attempt each run finished on, by run id.
func (g gatewayStack) attemptsOf(ctx context.Context, t *testing.T, runs map[string]string) map[string]int {
	t.Helper()
	all, err := g.Runs(ctx)
	require.NoError(t, err)
	attempts := make(map[string]int, len(runs))
	for _, run := range all {
		attempts[run.ID] = run.Attempt
	}
	out := make(map[string]int, len(runs))
	for _, runID := range runs {
		out[runID] = attempts[runID]
	}
	return out
}

// checkWorkerRuns checks the runs of a scenario once its last kill is over. From the database: none
// is lost or stuck, each completed with exactly one attempt that succeeded, and no task stays open.
// From the ledgers of the workers: no attempt was given out twice, and every attempt of a run
// carried the one key of that run.
func (g gatewayStack) checkWorkerRuns(ctx context.Context, t *testing.T, accepted map[string]string, workers ...*WorkerClient) {
	t.Helper()
	rep, err := g.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	t.Logf("runs: %s", rep)
	assert.Zero(t, rep.Lost(), rep.String())
	assert.Empty(t, rep.NotCompleted, rep.String())
	assert.Empty(t, rep.DuplicateTriggers, "trigger keys with more than one run")

	rows, err := g.DB.Query(ctx, `
		SELECT run_id::text || ': ' || count(*) FILTER (WHERE outcome = 'succeeded') || ' succeeded, '
		       || count(*) FILTER (WHERE outcome IS NULL) || ' open'
		FROM run_attempts WHERE run_id = ANY ($1::uuid[]) GROUP BY run_id
		HAVING count(*) FILTER (WHERE outcome = 'succeeded') <> 1 OR count(*) FILTER (WHERE outcome IS NULL) > 0`,
		runIDsOf(accepted))
	require.NoError(t, err)
	wrong, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	assert.Empty(t, wrong, "runs without exactly one attempt that succeeded")

	owner := make(map[string]string, len(accepted))
	for _, runID := range accepted {
		tasks := tasksFor(runID, workers...)
		if !assert.NotEmpty(t, tasks, "no worker got run %s", runID) {
			continue
		}
		key, given := tasks[0].IdempotencyKey, map[int32]int{}
		assert.NotEmpty(t, key, "run %s has no key", runID)
		assert.Empty(t, owner[key], "two runs share a key")
		owner[key] = runID
		for _, task := range tasks {
			given[task.Attempt]++
			assert.Equal(t, key, task.IdempotencyKey, "run %s changed its key", runID)
		}
		for attempt, n := range given {
			assert.Equal(t, 1, n, "attempt %d of run %s went out more than once", attempt, runID)
		}
	}

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var open int
		assert.NoError(c, g.DB.QueryRow(ctx, `
			SELECT count(*) FROM worker_tasks WHERE project_id = $1 AND status IN ('assigned', 'accepted')`, g.ProjectID()).Scan(&open))
		assert.Zero(c, open, "tasks nobody will answer hold slots of their workers")
	}, recoveryBound, 100*time.Millisecond)
}

// addTo adds the runs of a round to those of the scenario.
func addTo(accepted, runs map[string]string) { maps.Copy(accepted, runs) }
