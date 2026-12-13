//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/sourcegraph/conc/pool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

const (
	// replicaLoadRate is the trigger load of the failover, in runs a second, and
	// replicaLoadInFlight bounds the triggers that wait for the outage to end.
	replicaLoadRate     = 50
	replicaLoadInFlight = 64
	// replicaWarmUp and replicaAfter are how long the load runs before the kill
	// and after the failover.
	replicaWarmUp = 15 * time.Second
	replicaAfter  = 15 * time.Second
	// replicaPromoteAfter is how long the database stays without a primary
	// before its operator promotes the standby.
	replicaPromoteAfter = 5 * time.Second
	// replicaAsyncLag is how far the standby of the asynchronous variant is
	// behind when the primary dies.
	replicaAsyncLag = time.Second
	// replicaAsyncSettle is how long the asynchronous variant, which nothing is
	// asserted about, waits for its runs to finish.
	replicaAsyncSettle = time.Minute
)

// slowSingletons are the locks of the loops whose next pass can come later than
// the failover bound, with how often they pass. No holder is expected in the
// test; it checks that the promoted server has the lock free for the next pass.
// Every other singleton must be held again within the bound.
var slowSingletons = map[string]string{
	"anomalyMonitorLockID":             "15m",
	"dlqAgeOutAdvisoryLockID":          "24h",
	"indexMaintainerAdvisoryLockID":    "24h",
	"partitionEnsurerAdvisoryLockID":   "24h",
	"partitionReclaimerAdvisoryLockID": "off by default",
	"planDriftAdvisoryLockID":          "24h",
	"promoterAdvisoryLockID":           "1m",
	"retentionAlertsLockID":            "1m",
	"retentionBuffersLockID":           "15m",
	"retentionConnectionsLockID":       "1h",
	"retentionEngineLockID":            "15m",
	"retentionEventsLockID":            "10m",
	"retentionKeysLockID":              "5m",
	"retentionPurgeLockID":             "1h",
	"retentionRunsLockID":              "5m",
	"sloEvaluatorLockID":               "5m",
	"statsAggregatorLockID":            "1h",
}

// singletonLocks reads the advisory lock key of every singleton from the source
// of the packages that define them, so a new singleton joins the test by itself.
func singletonLocks(t *testing.T) (frequent, slow map[string]int64) {
	t.Helper()
	frequent, slow = make(map[string]int64), make(map[string]int64)
	for _, dir := range []string{"../scheduler", "../store"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		require.NoError(t, err)
		for _, path := range files {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
			require.NoError(t, err)
			for name, key := range lockConstants(t, file) {
				if _, ok := slowSingletons[name]; ok {
					slow[name] = key
				} else {
					frequent[name] = key
				}
			}
		}
	}
	require.Len(t, slow, len(slowSingletons), "slowSingletons names a lock that no longer exists")
	require.Contains(t, frequent, "outboxRelayLockID")
	require.Contains(t, frequent, "timerLeaderLockID")
	require.Contains(t, frequent, "cronLeaderLockID")
	require.Contains(t, frequent, "reaperAdvisoryLockID")
	return frequent, slow
}

// lockConstants returns the constants of a file named as a lock's key.
func lockConstants(t *testing.T, file *ast.File) map[string]int64 {
	t.Helper()
	out := make(map[string]int64)
	for _, decl := range file.Decls {
		group, ok := decl.(*ast.GenDecl)
		if !ok || group.Tok != token.CONST {
			continue
		}
		for _, spec := range group.Specs {
			value, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, name := range value.Names {
				if !strings.HasSuffix(name.Name, "LockID") {
					continue
				}
				require.Less(t, i, len(value.Values), "%s has no value of its own", name.Name)
				literal, ok := value.Values[i].(*ast.BasicLit)
				require.True(t, ok, "%s is not a literal", name.Name)
				key, err := strconv.ParseInt(literal.Value, 0, 64)
				require.NoError(t, err, name.Name)
				out[name.Name] = key
			}
		}
	}
	return out
}

// lockHolders watches a server until a session held each lock, and returns how
// long after since each was first seen held. A pass may hold its lock for only a
// few milliseconds, so a time is when the watch saw the holder: at the latest one
// pass or more after it took the lock. It stops at since + within.
func lockHolders(ctx context.Context, host string, locks map[string]int64, since time.Time, within time.Duration) (map[string]time.Duration, error) {
	ctx, cancel := context.WithDeadline(ctx, since.Add(within))
	defer cancel()
	names := make(map[int64]string, len(locks))
	for name, key := range locks {
		names[key] = name
	}
	seen := make(map[string]time.Duration, len(locks))
	err := onServer(ctx, host, func(conn *pgx.Conn) error {
		for len(seen) < len(locks) {
			rows, err := conn.Query(ctx, `
				SELECT (classid::bigint << 32) | objid::bigint FROM pg_locks
				WHERE locktype = 'advisory' AND granted AND objsubid = 1`)
			if err != nil {
				return err
			}
			held, err := pgx.CollectRows(rows, pgx.RowTo[int64])
			if err != nil {
				return err
			}
			for _, key := range held {
				name, ok := names[key]
				if _, done := seen[name]; ok && !done {
					seen[name] = time.Since(since)
				}
			}
			if err := sleepCtx(ctx, time.Millisecond); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil && ctx.Err() == nil {
		return seen, fmt.Errorf("watch the singleton locks: %w", err)
	}
	return seen, nil
}

// heldLocks returns the locks that a session of the server holds now, by asking
// for each one.
func heldLocks(ctx context.Context, host string, locks map[string]int64) ([]string, error) {
	var held []string
	err := onServer(ctx, host, func(conn *pgx.Conn) error {
		for _, name := range slices.Sorted(maps.Keys(locks)) {
			var free bool
			if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1) AND pg_advisory_unlock($1)`, locks[name]).Scan(&free); err != nil {
				return err
			}
			if !free {
				held = append(held, name)
			}
		}
		return nil
	})
	return held, err
}

// missing returns the locks no holder was seen for.
func missing(locks map[string]int64, seen map[string]time.Duration) []string {
	var out []string
	for name := range locks {
		if _, ok := seen[name]; !ok {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

// firstTrigger sends triggers one after the other, each with a key of its own,
// until one is answered with 2xx, and returns when that was. Runs it started are
// added to acknowledged.
func firstTrigger(ctx context.Context, s *Stack, jobID string, acknowledged map[string]string) (time.Time, error) {
	var last TriggerResult
	var lastErr error
	for i := 0; ; i++ {
		key := fmt.Sprintf("probe-%06d", i)
		// A request that waits for the database must not hide the moment it is back.
		rctx, cancel := context.WithTimeout(ctx, time.Second)
		last, lastErr = s.TriggerOnce(rctx, jobID, key)
		cancel()
		if lastErr == nil && last.Status >= http.StatusOK && last.Status < http.StatusMultipleChoices && last.RunID != "" {
			acknowledged[key] = last.RunID
			return time.Now(), nil
		}
		if err := sleepCtx(ctx, 20*time.Millisecond); err != nil {
			return time.Time{}, fmt.Errorf("no trigger succeeded: %w (last status %d: %s %w)", err, last.Status, last.Refusal, lastErr)
		}
	}
}

// firstClaim waits for the first attempt that began after dead, when the killed
// primary was gone, so the promoted server made it. Every clock here is this
// machine's.
func firstClaim(ctx context.Context, s *Stack, dead time.Time) (time.Time, error) {
	claimed, _, err := pollUntil(ctx, failoverBound, func(ctx context.Context) (*time.Time, error) {
		var at *time.Time
		err := s.DB.QueryRow(ctx, `SELECT min(started_at) FROM run_attempts WHERE project_id = $1 AND started_at > $2`,
			s.ProjectID(), dead).Scan(&at)
		return at, err
	}, func(at *time.Time) bool { return at != nil })
	if err != nil {
		return time.Time{}, fmt.Errorf("read the first claim: %w", err)
	}
	if claimed == nil {
		return time.Time{}, errors.New("no run was claimed")
	}
	return *claimed, nil
}

// replicaFailover is what one failover did.
type replicaFailover struct {
	s *Stack
	// acknowledged maps the trigger keys answered with 2xx to their runs, and
	// failed holds the keys that never were, with the last error.
	acknowledged map[string]string
	failed       map[string]error
	// promoted, trigger and claim are times since the kill: the standby took
	// writes, the first trigger was acknowledged, the first run was claimed.
	promoted, trigger, claim time.Duration
	// unmet is why a trigger or a claim did not work again within the bound.
	unmet error
	// frequent and slow are the singletons' locks; leaders is when each frequent
	// one was seen held again, since the kill.
	frequent, slow map[string]int64
	leaders        map[string]time.Duration
	// slowHeld are the slow ones something holds after the failover.
	slowHeld []string
	// exited are the processes that did not survive the failover.
	exited []string
	// inFlight is how many calls the endpoint had open at the kill.
	inFlight int
	// refused is how many connections the proxy turned away.
	refused int
	report  Report
}

// downtime is from the kill until both triggers and claims work again.
func (f replicaFailover) downtime() time.Duration { return max(f.trigger, f.claim) }

// failOver runs a steady load on an API and two engine processes, kills the
// primary of their database, promotes its standby five seconds later, and waits
// for the runs to finish.
func failOver(ctx context.Context, t *testing.T, cfg PairConfig, settle time.Duration) replicaFailover {
	t.Helper()
	s, pair := StartOnPair(t, Config{Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 200 * time.Millisecond}}, cfg)
	f := replicaFailover{s: s, acknowledged: make(map[string]string)}
	f.frequent, f.slow = singletonLocks(t)
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "replica-failover"})
	require.NoError(t, err)

	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: replicaLoadRate, Concurrency: replicaLoadInFlight})
	require.NoError(t, sleepCtx(ctx, replicaWarmUp))
	before, err := lockHolders(ctx, pair.primaryHost, f.frequent, time.Now(), failoverBound)
	require.NoError(t, err)
	require.Empty(t, missing(f.frequent, before), "singletons with no holder before the failover")
	if cfg.Async {
		require.NoError(t, pair.StopStreaming(ctx))
		require.NoError(t, sleepCtx(ctx, replicaAsyncLag))
	}

	for _, c := range s.Endpoint.Calls() {
		if c.InFlight() {
			f.inFlight++
		}
	}
	killed := time.Now()
	require.NoError(t, pair.KillPrimary(ctx))
	dead := time.Now()

	bound, cancel := context.WithDeadline(ctx, killed.Add(failoverBound))
	defer cancel()
	measures := pool.New().WithErrors()
	measures.Go(func() error {
		at, err := firstTrigger(bound, s, jobID, f.acknowledged)
		if err == nil {
			f.trigger = at.Sub(killed)
		}
		return err
	})
	require.NoError(t, sleepCtx(ctx, time.Until(killed.Add(replicaPromoteAfter))))
	require.NoError(t, pair.PromoteStandby(ctx))
	f.promoted = time.Since(killed)
	measures.Go(func() error {
		at, err := firstClaim(bound, s, dead)
		if err == nil {
			f.claim = at.Sub(killed)
		}
		return err
	})
	measures.Go(func() error {
		var err error
		f.leaders, err = lockHolders(ctx, pair.standbyHost, f.frequent, killed, failoverBound)
		return err
	})
	if f.unmet = measures.Wait(); f.unmet != nil {
		t.Logf("the failover bound of %s passed: %v\n%s", failoverBound, f.unmet, s.DescribeDatabase(ctx))
	}
	_, f.refused = pair.Proxy.Stats()
	f.slowHeld, err = heldLocks(ctx, pair.standbyHost, f.slow)
	require.NoError(t, err)

	require.NoError(t, sleepCtx(ctx, replicaAfter))
	accepted, failed := load.Stop()
	maps.Copy(f.acknowledged, accepted)
	f.failed = failed
	for _, p := range s.Processes() {
		if !p.Running() || p.Starts() != 1 {
			f.exited = append(f.exited, p.Name())
		}
	}
	f.report, err = s.WaitFinished(ctx, f.acknowledged, settle, AllowAnyTerminal())
	require.NoError(t, err)
	return f
}

// log writes the numbers of the failover, which the phase's exit report quotes.
func (f replicaFailover) log(t *testing.T, variant string) {
	t.Helper()
	ms := func(d time.Duration) time.Duration { return d.Round(time.Millisecond) }
	t.Logf("%s failover: downtime %s (first trigger %s, first claim %s), standby promoted %s after the kill",
		variant, ms(f.downtime()), ms(f.trigger), ms(f.claim), ms(f.promoted))
	names := slices.SortedFunc(maps.Keys(f.leaders), func(a, b string) int { return int(f.leaders[a] - f.leaders[b]) })
	parts := make([]string, 0, len(names))
	for _, name := range names {
		parts = append(parts, fmt.Sprintf("%s=%s", name, ms(f.leaders[name])))
	}
	t.Logf("%s failover: %d singletons held again: %s", variant, len(names), strings.Join(parts, " "))
	t.Logf("%s failover: %d calls in flight at the kill, %d connections refused, %d of %d acknowledged runs lost, %d triggers never acknowledged",
		variant, f.inFlight, f.refused, len(f.report.Missing), len(f.acknowledged), len(f.failed))
	t.Logf("%s runs: %s", variant, f.report)
}

// endedWithoutReason returns the finished runs whose row does not say why they
// did not complete.
func endedWithoutReason(ctx context.Context, s *Stack) ([]string, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT id || ' ' || state FROM runs
		WHERE project_id = $1 AND state = ANY($2)
		  AND failure_reason IS NULL AND COALESCE(error, '') = ''`,
		s.ProjectID(), []string{
			string(domain.RunStateFailed), string(domain.RunStateTimedOut), string(domain.RunStateExpired),
			string(domain.RunStateCanceled), string(domain.RunStateDeadLetter),
		})
	if err != nil {
		return nil, fmt.Errorf("read runs that ended without a reason: %w", err)
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// TestReplicaFailoverUnderLoad is the failover of the production database
// topology: an API and two engine processes run 50 runs a second on a primary
// with a synchronous standby, the primary dies, and the standby is promoted.
func TestReplicaFailoverUnderLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	f := failOver(ctx, t, PairConfig{}, recoveryBound)
	f.log(t, "synchronous")

	t.Run("DUR-435 a replica failover loses no acknowledged run", func(t *testing.T) {
		require.Greater(t, len(f.acknowledged), replicaLoadRate*int(replicaWarmUp.Seconds())/2, "the load triggered too few runs")
		require.Positive(t, f.inFlight, "no call was in flight at the kill")
		assert.Empty(t, f.report.Missing, "acknowledged runs with no row")
		assert.Empty(t, f.report.NotFinished, f.report.String())
		assert.Empty(t, f.failed, "trigger keys that never got a run")
		unexplained, err := endedWithoutReason(ctx, f.s)
		require.NoError(t, err)
		assert.Empty(t, unexplained, "runs that ended with no reason")
	})

	t.Run("DUR-435 no run repeats beyond its idempotency key", func(t *testing.T) {
		assert.Empty(t, f.report.DuplicateTriggers, "trigger keys with more than one run")
		assert.Empty(t, f.report.UnknownEffects, "effects of runs the promoted server does not have")
		assert.Empty(t, f.report.CompletedWithoutEffect, "completed runs that called nothing")
		keys := callKeys(f.s.Endpoint.Calls())
		owner := make(map[string]string, len(keys))
		for runID, sent := range keys {
			if assert.Len(t, sent, 1, "run %s sent more than one idempotency key", runID) {
				assert.Empty(t, owner[sent[0]], "runs %s and %s share an idempotency key", runID, owner[sent[0]])
				owner[sent[0]] = runID
			}
		}
	})

	t.Run("DUR-435 triggers and claims work again within the failover bound", func(t *testing.T) {
		require.NoError(t, f.unmet)
		assert.Empty(t, f.exited, "processes that exited instead of reconnecting")
		assert.GreaterOrEqual(t, f.downtime(), replicaPromoteAfter, "work went on with no primary")
		checkBar(t, "DUR-435", f.downtime(), failoverBound, "from the kill to the first trigger and claim")
	})

	t.Run("DUR-435 every singleton has a holder again", func(t *testing.T) {
		assert.Empty(t, missing(f.frequent, f.leaders), "singletons with no holder %s after the kill", failoverBound)
		assert.Empty(t, f.slowHeld, "locks the next pass of a slow singleton would not get")
	})
}

// TestReplicaFailoverUnderLoadAsync is the same failover with an asynchronous
// standby that is a second behind. It reports the acknowledged runs that are
// lost, which is why production needs a synchronous standby, and gates nothing.
func TestReplicaFailoverUnderLoadAsync(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	f := failOver(ctx, t, PairConfig{Async: true}, replicaAsyncSettle)
	f.log(t, fmt.Sprintf("asynchronous (%s behind)", replicaAsyncLag))
	for _, problem := range f.report.Problems() {
		t.Logf("asynchronous failover finding: %s", problem)
	}
}
