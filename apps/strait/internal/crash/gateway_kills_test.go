//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// TestGatewayKills runs a job through an api, an engine and two gateways, and then kills the gateway
// that a run goes through: while its worker works, before it took the task, and after it stored the
// answer. The engine lives on throughout. Each scenario triggers its own runs.
func TestGatewayKills(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(15*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, roomyGateways, 2)
	clock := newKillClock(t)

	t.Run("E2E-003 a job through three processes", g.throughThreeProcesses(ctx))
	t.Run("RUNS-273 WRK-115 WRK-116 killed while its workers work", func(t *testing.T) { g.killWhileWorking(ctx, t, clock) })
	t.Run("DUR-044 killed before delivery", func(t *testing.T) { g.killBeforeDelivery(ctx, t, clock) })
	t.Run("DUR-442 killed after the answer was stored", g.killAfterAnswer(ctx))
}

// throughThreeProcesses is the journey of one run: accepted by api, given to a worker by the gateway
// that holds its stream, and moved by the engine alone.
func (g gatewayStack) throughThreeProcesses(ctx context.Context) func(*testing.T) {
	return func(t *testing.T) {
		api, engine, gateway := g.Process(apiName), g.Process("engine"), g.Process("gateway-1")
		w := g.worker(ctx, t, "journey", g.addrs[:1], nil)
		defer g.retire(ctx, t, w)
		readRun := func(t *testing.T, runID string) domain.JobRun {
			t.Helper()
			status, body, err := probe(ctx, api, "/v2/runs/"+runID, g.InternalSecret(), g.ProjectID())
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, status, body)
			var run domain.JobRun
			require.NoError(t, json.Unmarshal([]byte(body), &run))
			return run
		}

		t.Run("E2E-003 a run triggered on api, run by a worker of a gateway and finished by the engine", func(t *testing.T) {
			w.Hold()
			runs := g.triggerRuns(ctx, t, "journey", 1)
			task := waitNewTasks(ctx, t, w, 0, 1)[0]
			assert.Equal(t, runs["journey-0"], task.RunID)
			assert.Equal(t, g.addrs[0], task.Gateway)
			assert.Equal(t, domain.RunStateRunning, readRun(t, task.RunID).Status)
			w.Release()
			g.requireCompleted(ctx, t, runs)

			run := readRun(t, task.RunID)
			assert.Equal(t, domain.RunStateCompleted, run.Status)
			assert.JSONEq(t, `{"ok":true}`, string(run.Result), "the worker's answer is the run's result")
			assert.Equal(t, 1, run.Attempt)
			var delivered bool
			require.NoError(t, g.DB.QueryRow(ctx, `
				SELECT t.gateway_id = w.gateway_id AND t.engine_id IS NOT NULL AND t.status = 'completed'
				FROM worker_tasks t JOIN workers w ON w.id = t.worker_id AND w.project_id = t.project_id
				WHERE t.run_id = $1`, task.RunID).Scan(&delivered))
			assert.True(t, delivered, "the run did not go from an engine through the worker's gateway")
			for _, p := range []*Process{api, engine, gateway} {
				assert.Equal(t, 1, p.Starts(), "%s was restarted", p.Name())
			}
		})

		t.Run("E2E-003 without the engine, api accepts a run and the gateway leaves it alone", func(t *testing.T) {
			require.NoError(t, engine.Kill())
			seen := len(w.Tasks())
			runs := g.triggerRuns(ctx, t, "no-engine", 1)
			require.NoError(t, sleepCtx(ctx, 2*time.Second))
			assert.Equal(t, domain.RunStateQueued, readRun(t, runs["no-engine-0"]).Status)
			assert.Len(t, w.Tasks(), seen, "a run was given out with no engine alive")
			require.NoError(t, engine.Start(ctx))
			g.requireCompleted(ctx, t, runs)
			g.checkWorkerRuns(ctx, t, runs, w)
		})
	}
}

// killWhileWorking kills, round after round, the gateway every worker is on. Half of the workers
// hold their attempt through the kill, and half answer at about the same moment.
func (g gatewayStack) killWhileWorking(ctx context.Context, t *testing.T, clock killClock) {
	t.Helper()
	const roaming = 4
	gateways := []*Process{g.Process("gateway-1"), g.Process("gateway-2")}
	workers := make([]*WorkerClient, roaming)
	for i := range workers {
		workers[i] = g.worker(ctx, t, fmt.Sprintf("roaming-%d", i), g.addrs, nil)
	}
	defer g.retire(ctx, t, workers...)

	accepted := map[string]string{}
	var held []string
	claims := make([]time.Duration, 0, gatewayRounds)
	for round := range gatewayRounds {
		victim, at := gateways[round%2], g.addrs[round%2]
		seen := make([]int, roaming)
		for i, w := range workers {
			w.Hold()
			seen[i] = len(w.Tasks())
		}
		runs := g.triggerRuns(ctx, t, fmt.Sprintf("working-%d", round), roaming)
		addTo(accepted, runs)
		for i, w := range workers {
			task := waitNewTasks(ctx, t, w, seen[i], 1)[0]
			require.Equal(t, at, task.Gateway, "round %d: worker %d is not on the gateway to kill", round, i)
			if i < roaming/2 {
				held = append(held, task.RunID)
			}
		}

		require.NoError(t, sleepCtx(ctx, clock.upTo(300*time.Millisecond)))
		answers := tasks.New(t)
		for _, w := range workers[roaming/2:] {
			wait := clock.upTo(answerRace)
			answers.Go(func() {
				_ = sleepCtx(ctx, wait)
				w.Release()
			})
		}
		require.NoError(t, sleepCtx(ctx, clock.upTo(answerRace)))
		killed := time.Now()
		require.NoError(t, victim.Kill())
		dead := time.Now()
		answers.Wait()
		for _, w := range workers[:roaming/2] {
			w.Release()
		}
		require.NoError(t, victim.Start(ctx))
		g.requireCompleted(ctx, t, runs)

		var claimed time.Time
		require.NoError(t, g.DB.QueryRow(ctx, `
			SELECT min(delivered_at) FROM worker_tasks WHERE run_id = ANY ($1::uuid[]) AND delivered_at > $2`,
			runIDsOf(runs), dead).Scan(&claimed))
		claims = append(claims, claimed.Sub(killed))
		for i, w := range workers {
			require.Equal(t, g.addrs[(round+1)%2], w.Gateway(), "round %d: worker %d did not move to the live gateway", round, i)
		}
	}

	attempts, retried := g.attemptsOf(ctx, t, accepted), 0
	for _, attempt := range attempts {
		if attempt > 1 {
			retried++
		}
	}
	t.Logf("%d kills, %d runs: %d lost their attempt and were tried again, %d were answered before the kill",
		gatewayRounds, len(accepted), retried, len(accepted)-retried)
	t.Logf("WRK-116: from the kill to the first claim on the live gateway: p50 %s, max %s",
		Percentile(claims, 50).Round(time.Millisecond), slices.Max(claims).Round(time.Millisecond))

	t.Run("RUNS-273 a killed gateway's attempt is accepted once or tried again with the same key", func(t *testing.T) {
		g.checkWorkerRuns(ctx, t, accepted, workers...)
		for _, runID := range held {
			assert.Equal(t, 2, attempts[runID], "run %s was held through the kill", runID)
		}
	})

	t.Run("WRK-115 every worker reconnects to a live gateway and no run is lost", func(t *testing.T) {
		for i, w := range workers {
			assert.Equal(t, 1+gatewayRounds, w.Streams(), "streams of worker %d", i)
		}
		var active int
		require.NoError(t, g.DB.QueryRow(ctx, `
			SELECT count(*) FROM workers WHERE project_id = $1 AND status = 'active' AND id LIKE 'roaming-%'`, g.ProjectID()).Scan(&active))
		assert.Equal(t, roaming, active)
	})

	t.Run("WRK-116 the first claim on a live gateway comes within the failover bound", func(t *testing.T) {
		require.Len(t, claims, gatewayRounds)
		checkBar(t, "WRK-116", slices.Max(claims), failoverBound, "from the kill to the first claim on a live gateway")
	})
}

// deliveryKill is how a round of killBeforeDelivery goes.
type deliveryKill int

const (
	// workerStays: the gateway dies before it takes the task, and its worker connects nowhere else.
	workerStays deliveryKill = iota
	// workerMoves: the same, and the worker connects to the other gateway.
	workerMoves
	// deliveryRace: the gateway dies at about the moment it takes the task.
	deliveryRace
)

// killBeforeDelivery kills the gateway an engine has just addressed a task to. A gateway that is
// stopped first cannot have taken it.
func (g gatewayStack) killBeforeDelivery(ctx context.Context, t *testing.T, clock killClock) {
	t.Helper()
	const perRound = 2
	victim := g.Process("gateway-1")
	// It has fewer slots than the other worker, so the engine asks the other one first.
	standby := g.worker(ctx, t, "standby", g.addrs[1:], func(c *WorkerClientConfig) { c.Slots = perRound })
	defer g.retire(ctx, t, standby)

	accepted, undelivered := map[string]string{}, map[string]string{}
	workers := make([]*WorkerClient, 0, 1+gatewayRounds)
	workers = append(workers, standby)
	slowest := map[deliveryKill]time.Duration{}
	for round := range gatewayRounds {
		kind := []deliveryKill{workerStays, workerMoves, deliveryRace, workerMoves, deliveryRace}[round%5]
		w := g.worker(ctx, t, "addressed", g.addrs, func(c *WorkerClientConfig) {
			c.Slots = 4
			c.NoReconnect = kind == workerStays
		})
		workers = append(workers, w)
		if kind != deliveryRace {
			require.NoError(t, sleepCtx(ctx, routeView))
			require.NoError(t, victim.Pause())
		}
		runs := g.triggerRuns(ctx, t, fmt.Sprintf("delivery-%d", round), perRound)
		addTo(accepted, runs)
		if kind != deliveryRace {
			addTo(undelivered, runs)
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				rows, err := g.taskRows(ctx, runs)
				assert.NoError(c, err)
				assert.Len(c, rows, perRound, "the engine has not written the tasks")
			}, claimPatience, 10*time.Millisecond)
		}
		require.NoError(t, sleepCtx(ctx, clock.upTo(answerRace)))
		killed := time.Now()
		require.NoError(t, victim.Kill())
		require.NoError(t, victim.Start(ctx))
		g.requireCompleted(ctx, t, runs)
		slowest[kind] = max(slowest[kind], time.Since(killed))
		w.Stop()
	}
	t.Logf("from the kill to the end of the runs, at most: worker stays away %s, worker moves %s, race %s",
		slowest[workerStays].Round(time.Millisecond), slowest[workerMoves].Round(time.Millisecond), slowest[deliveryRace].Round(time.Millisecond))

	t.Run("DUR-044 a call for a gateway that died before delivery goes to a live one inside the same attempt", func(t *testing.T) {
		g.checkWorkerRuns(ctx, t, accepted, workers...)
		for runID, attempt := range g.attemptsOf(ctx, t, undelivered) {
			assert.Equal(t, 1, attempt, "run %s spent an attempt on a call nobody got", runID)
			calls := tasksFor(runID, workers...)
			if assert.Len(t, calls, 1, "calls of run %s", runID) {
				assert.Equal(t, g.addrs[1], calls[0].Gateway)
			}
		}
		rows, err := g.taskRows(ctx, undelivered)
		require.NoError(t, err)
		first := map[string]bool{}
		for _, row := range rows {
			if !first[row.RunID] {
				first[row.RunID] = true
				assert.Equal(t, "addressed", row.Worker)
				assert.Nil(t, row.Delivered, "run %s was taken by the gateway that was stopped: %+v", row.RunID, rows)
			}
		}
	})

	t.Run("DUR-044 the engine does not wait for the dead gateway's stream", func(t *testing.T) {
		// The stream's lease would take 90 s. Nothing tells the engine about a worker that stays away,
		// so it waits out its patience, and the reads around that are up to a second apart.
		assert.Less(t, slowest[workerStays], 2*claimPatience)
		assert.Less(t, slowest[workerMoves], claimPatience, "the worker's return did not bring its tasks along")
	})
}

// killAfterAnswer kills the gateway between the commit of a worker's answer and the notification of
// the engine.
func (g gatewayStack) killAfterAnswer(ctx context.Context) func(*testing.T) {
	return func(t *testing.T) {
		const rounds = 4
		victim := g.Process("gateway-1")
		accepted := map[string]string{}
		workers := make([]*WorkerClient, 0, rounds)
		var slowest time.Duration
		for round := range rounds {
			require.NoError(t, victim.Kill())
			startArmed(ctx, t, victim, crashpoint.WorkersAfterResultRow)
			w := g.worker(ctx, t, "answering", g.addrs, nil)
			workers = append(workers, w)
			runs := g.triggerRuns(ctx, t, fmt.Sprintf("answer-%d", round), 1)
			addTo(accepted, runs)
			requireKilledAtPoint(ctx, t, victim)
			killed := time.Now()
			g.requireCompleted(ctx, t, runs)
			slowest = max(slowest, time.Since(killed))
			w.Stop()
		}
		require.NoError(t, victim.Start(ctx))
		t.Logf("from the kill to the end of the run, at most %s", slowest.Round(time.Millisecond))

		t.Run("DUR-442 an answer stored by a gateway that dies before it tells the engine ends the run", func(t *testing.T) {
			g.checkWorkerRuns(ctx, t, accepted, workers...)
			for runID, attempt := range g.attemptsOf(ctx, t, accepted) {
				assert.Equal(t, 1, attempt, "run %s was tried again although its answer was stored", runID)
			}
		})
	}
}
