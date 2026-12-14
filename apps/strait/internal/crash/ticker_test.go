//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/scheduler"
)

// startLatencies reads how long each run created in the window waited for its first attempt.
func startLatencies(ctx context.Context, t *testing.T, s *Stack, from, to time.Time) []time.Duration {
	t.Helper()
	rows, err := s.DB.Query(ctx, `
		SELECT EXTRACT(EPOCH FROM a.started_at - r.created_at)::float8
		FROM runs r JOIN run_attempts a ON a.run_id = r.id AND a.attempt_number = 1
		WHERE r.project_id = $1 AND a.started_at IS NOT NULL AND r.created_at BETWEEN $2 AND $3`, s.ProjectID(), from, to)
	require.NoError(t, err)
	seconds, err := pgx.CollectRows(rows, pgx.RowTo[float64])
	require.NoError(t, err)
	waited := make([]time.Duration, 0, len(seconds))
	for _, sec := range seconds {
		waited = append(waited, time.Duration(sec*float64(time.Second)))
	}
	return waited
}

// holdWhenFree waits in line for a lock, so that this session gets it at the moment its
// holder dies, and keeps it for a while: no engine can lead meanwhile. It returns when the
// session took the lock and when it gave it back.
func holdWhenFree(ctx context.Context, s *Stack, lockID int64, keep time.Duration) (from, to time.Time, err error) {
	conn, err := s.DB.Acquire(ctx)
	if err != nil {
		return from, to, fmt.Errorf("open the session: %w", err)
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, lockID); err != nil {
		return from, to, fmt.Errorf("wait for lock %d: %w", lockID, err)
	}
	from = time.Now()
	slept := sleepCtx(ctx, keep)
	to = time.Now()
	if _, err := conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, lockID); err != nil {
		return from, to, fmt.Errorf("give back lock %d: %w", lockID, err)
	}
	return from, to, slept
}

// TestTickerLeaderKill kills the engine that runs the queue ticker, again and again under
// load. Nobody ticks in the background until another engine leads, and the runs that are
// triggered meanwhile start all the same: each claim forces its own tick. After the last
// kill no engine may lead for a while, so many runs start in the gap.
func TestTickerLeaderKill(t *testing.T) {
	const (
		rounds   = 3
		lateness = 5 * time.Second
		// noTicker is how long the last gap is kept open, and startBound what a start may
		// take in it: far more than a claim takes, and far less than the 20 s after which
		// the reconciler would send a run again that no claim saw.
		noTicker   = 8 * time.Second
		startBound = time.Second
	)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	s, _, owners := startThreeEngines(ctx, t, Config{
		Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 200 * time.Millisecond},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "ticker"})
	require.NoError(t, err)
	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 40})
	require.NoError(t, sleepCtx(ctx, 5*time.Second))

	tickerLock := singletonLock(scheduler.QueueTickerName)
	type gap struct {
		killed time.Time
		took   time.Duration
	}
	gaps := make([]gap, 0, rounds)
	for round := range rounds {
		wctx, done := context.WithTimeout(ctx, scheduler.FailoverTarget)
		leader, err := owners.WaitHolder(wctx, tickerLock, nil)
		require.NoError(t, err)
		killed := time.Now()
		require.NoError(t, leader.Process.Kill())
		next, err := owners.WaitHolder(wctx, tickerLock, func(p *Process) bool { return p != leader.Process })
		require.NoError(t, err)
		gaps = append(gaps, gap{killed: killed, took: time.Since(killed)})
		done()
		t.Logf("%s killed, %s ticks %s later", leader.Process.Name(), next.Process.Name(), time.Since(killed).Round(time.Millisecond))
		require.NoError(t, sleepCtx(ctx, 4*time.Second))
		require.NoError(t, leader.Process.Start(ctx))
		require.NoError(t, sleepCtx(ctx, 2*time.Second+time.Duration(round)*350*time.Millisecond))
	}

	wctx, done := context.WithTimeout(ctx, scheduler.FailoverTarget+noTicker)
	defer done()
	last, err := owners.WaitHolder(wctx, tickerLock, nil)
	require.NoError(t, err)
	var from, to time.Time
	var holdErr error
	var holding conc.WaitGroup
	holding.Go(func() { from, to, holdErr = holdWhenFree(wctx, s, tickerLock, noTicker) })
	require.NoError(t, sleepCtx(wctx, time.Second))
	require.NoError(t, last.Process.Kill())
	holding.Wait()
	require.NoError(t, holdErr)
	_, err = owners.WaitHolder(wctx, tickerLock, func(p *Process) bool { return p != last.Process })
	require.NoError(t, err)
	tookAfter := time.Since(to)

	ended := time.Now()
	accepted, failed := load.Stop()
	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	t.Logf("runs: %s", rep)

	all := startLatencies(ctx, t, s, time.Time{}, ended)
	t.Logf("start latency of %d runs: p50=%s p99=%s max=%s", len(all), Percentile(all, 50), Percentile(all, 99), Percentile(all, 100))
	for i, g := range gaps {
		during := startLatencies(ctx, t, s, g.killed, g.killed.Add(g.took))
		t.Logf("kill %d, no ticker for %s, %d runs created meanwhile: max=%s", i+1, g.took.Round(time.Millisecond), len(during), Percentile(during, 100))
	}
	during := startLatencies(ctx, t, s, from, to)
	t.Logf("no ticker for %s, %d runs created meanwhile: p50=%s p99=%s max=%s",
		to.Sub(from).Round(time.Millisecond), len(during), Percentile(during, 50), Percentile(during, 99), Percentile(during, 100))

	t.Run("DUR-437 no run is lost while the ticker changes its engine", func(t *testing.T) {
		assert.Empty(t, failed)
		assert.Empty(t, rep.Problems(), rep.String())
	})
	for i, g := range gaps {
		t.Run(fmt.Sprintf("DUR-437 another engine ticks within the bound of kill %d", i+1), func(t *testing.T) {
			checkBar(t, "DUR-437", g.took, scheduler.FailoverTarget, "the queue had no ticker for")
			assert.Less(t, g.took, time.Second+lateness)
		})
	}
	t.Run("DUR-438 runs start as fast while no engine ticks", func(t *testing.T) {
		require.Greater(t, len(during), 100, "too few runs to speak of a p99")
		assert.Less(t, Percentile(during, 99), startBound)
		assert.Less(t, Percentile(all, 99), startBound)
		assert.Less(t, tookAfter, time.Second+lateness, "the lock was free and no engine led for")
	})
}
