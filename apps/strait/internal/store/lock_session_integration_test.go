//go:build integration

package store_test

import (
	"context"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil/netfault"
	"strait/internal/testutil/tasks"
)

const lockSessionTestID int64 = 900_100_990

// fastLiveness keeps the proportions of the real settings in a fraction of the
// time: a leader stops within 500ms, the server frees the lock between 1.8s and 2s.
var fastLiveness = store.LockSessionLiveness{
	PingInterval: 200 * time.Millisecond,
	PingTimeout:  300 * time.Millisecond,
	Lease:        2 * time.Second,
}

func lockSessionPool(t *testing.T, ctx context.Context, host string, port uint16) *pgxpool.Pool {
	t.Helper()
	cfg := testDB.Pool.Config()
	cfg.MaxConns = 2
	if host != "" {
		cfg.ConnConfig.Host, cfg.ConnConfig.Port = host, port
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

func TestDefaultLockSessionLivenessNoticesBeforeTheServerDoes(t *testing.T) {
	live := store.DefaultLockSessionLiveness
	assert.Less(t, live.LeaderNoticesWithin(), live.ServerFreesNoEarlierThan(),
		"the leader must stop before the server hands its lock to another")
	assert.Less(t, fastLiveness.LeaderNoticesWithin(), fastLiveness.ServerFreesNoEarlierThan())
}

func TestTRIG034_LeaderWhoseLockSessionGoesSilentIsReplaced(t *testing.T) {
	wg := tasks.New(t)
	defer wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	proxy, err := netfault.New(testDB.Pool.Config().ConnConfig.Host + ":" + portString(testDB.Pool.Config().ConnConfig.Port))
	require.NoError(t, err)
	t.Cleanup(proxy.Close)
	host, port := splitAddr(t, proxy.Addr())

	leader := store.New(lockSessionPool(t, ctx, host, port))
	leader.SetLockSessionLiveness(fastLiveness)
	standby := store.New(lockSessionPool(t, ctx, "", 0))
	standby.SetLockSessionLiveness(fastLiveness)
	// The pool waits for its dead connection to finish closing; the closed proxy lets it.
	t.Cleanup(proxy.Refuse)

	leading := make(chan struct{})
	stopped := make(chan time.Time, 1)
	leaderErr := make(chan error, 1)
	wg.Go(func() {
		_, err := leader.RunWithAdvisoryLock(ctx, lockSessionTestID, func(fnCtx context.Context) error {
			close(leading)
			<-fnCtx.Done()
			stopped <- time.Now()
			return fnCtx.Err()
		})
		leaderErr <- err
	})
	<-leading

	tryStandby := func() (bool, error) {
		return standby.RunWithAdvisoryLock(ctx, lockSessionTestID, func(context.Context) error { return nil })
	}
	acquired, err := tryStandby()
	require.NoError(t, err)
	require.False(t, acquired, "the lock is held while the leader's session is healthy")

	cutAt := time.Now()
	proxy.Blackhole()

	select {
	case at := <-stopped:
		assert.Less(t, at.Sub(cutAt), fastLiveness.LeaderNoticesWithin()+time.Second,
			"the leader stops once its ping times out")
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the leader kept leading on a session nothing answers")
	}
	require.ErrorIs(t, <-leaderErr, store.ErrLockSessionLost)

	deadline := time.Now().Add(10 * time.Second)
	for {
		acquired, err = standby.RunWithAdvisoryLock(ctx, lockSessionTestID, func(context.Context) error { return nil })
		require.NoError(t, err)
		if acquired {
			break
		}
		require.True(t, time.Now().Before(deadline), "the standby never took the lock")
		time.Sleep(100 * time.Millisecond)
	}
	assert.GreaterOrEqual(t, time.Since(cutAt), fastLiveness.ServerFreesNoEarlierThan()-200*time.Millisecond,
		"the server frees the lock only when the lease runs out")
	assert.Less(t, time.Since(cutAt), fastLiveness.Lease+2*time.Second)
}

func TestTRIG034_LockSessionLeaseEndsWithTheLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := lockSessionPool(t, ctx, "", 0)
	var before string
	require.NoError(t, pool.QueryRow(ctx, `SELECT current_setting('idle_session_timeout')`).Scan(&before))

	held, released, err := store.IdleLeaseOfLockSession(ctx, pool, lockSessionTestID+1, store.DefaultLockSessionLiveness)

	require.NoError(t, err)
	assert.Equal(t, "20s", held)
	assert.Equal(t, before, released, "the pool's connection gets its own setting back")
}

func portString(port uint16) string { return strconv.Itoa(int(port)) }

func splitAddr(t *testing.T, addr string) (string, uint16) {
	t.Helper()
	host, portText, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	port, err := strconv.ParseUint(portText, 10, 16)
	require.NoError(t, err)
	return host, uint16(port)
}

// An admission lock is taken with two integers. PostgreSQL keeps that lock space
// apart from the one bigint locks live in, so no project's key can ever wait on a
// leader lock or on a lock keyed on a text hash.
func TestTRIG044_AdmissionLockSharesNoSpaceWithBigintLocks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	project := "00000000-0000-0000-0000-00000000a001"
	key := store.ProjectAdmissionLockKey(project)
	// The single bigint a naive reader of the pair would build.
	asBigint := int64(key.Class)<<32 | int64(uint32(key.Object))

	holder, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = holder.Rollback(context.WithoutCancel(ctx)) }()
	_, err = holder.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, asBigint)
	require.NoError(t, err)

	other, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = other.Rollback(context.WithoutCancel(ctx)) }()
	_, err = other.Exec(ctx, `SET LOCAL lock_timeout = '1s'`)
	require.NoError(t, err)

	start := time.Now()
	require.NoError(t, store.LockProjectAdmission(ctx, other, project), "the bigint lock does not hold the admission lock")
	assert.Less(t, time.Since(start), 500*time.Millisecond)

	// Two transactions on one project still exclude each other.
	third, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = third.Rollback(context.WithoutCancel(ctx)) }()
	_, err = third.Exec(ctx, `SET LOCAL lock_timeout = '300ms'`)
	require.NoError(t, err)
	assert.Error(t, store.LockProjectAdmission(ctx, third, project), "the admission lock excludes a second holder")
}

// DUR-324: a panic in the leader's work must not leave the lock on a pooled
// connection. The scheduler restarts a component that panics, so the same
// process asks for the lock again: it would wait on its own idle session until
// the pool recycles it.
func TestDUR324_APanicInTheLeaderReleasesTheLock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool := lockSessionPool(t, ctx, "", 0)
	leader := store.New(pool)
	leader.SetLockSessionLiveness(fastLiveness)

	var recovered any
	func() {
		defer func() { recovered = recover() }()
		_, _ = leader.RunWithAdvisoryLock(ctx, lockSessionTestID+2, func(context.Context) error {
			panic("leader work failed")
		})
	}()
	require.Equal(t, "leader work failed", recovered, "the panic still reaches the caller")

	// The same pool, as a restarted component would use it.
	acquired, err := leader.RunWithAdvisoryLock(ctx, lockSessionTestID+2, func(context.Context) error { return nil })
	require.NoError(t, err)
	assert.True(t, acquired, "the lock is free once the leader's work ended, panic or not")

	var held bool
	require.NoError(t, pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND objid = $1::bigint & 4294967295)`,
		lockSessionTestID+2).Scan(&held))
	assert.False(t, held, "no session keeps the lock")
}

// Without its watcher a holder would not learn that the server gave its lock away, so
// its work ends like that of a holder whose session is lost.
func TestDUR324_AWatcherThatFailsEndsTheWorkOfTheLeader(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	leader := store.New(lockSessionPool(t, ctx, "", 0))
	// A ticker panics on an interval of zero.
	leader.SetLockSessionLiveness(store.LockSessionLiveness{PingTimeout: time.Second, Lease: time.Minute})

	acquired, err := leader.RunWithAdvisoryLock(ctx, lockSessionTestID+3, func(work context.Context) error {
		<-work.Done()
		return nil
	})

	assert.True(t, acquired)
	require.ErrorIs(t, err, store.ErrLockSessionLost)
	leader.SetLockSessionLiveness(fastLiveness)
	acquired, err = leader.RunWithAdvisoryLock(ctx, lockSessionTestID+3, func(context.Context) error { return nil })
	require.NoError(t, err)
	assert.True(t, acquired, "the lock is free again")
}

// Every session that takes a leader lock reports its holder, which is what the gap
// metric of the singletons reads.
func TestLeaderLocksReportTheirHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	url := testDB.ConnStr
	gap := func(lockID int64) time.Duration {
		seen, asked := store.LeaderLockSight(lockID)
		require.True(t, asked, "lock %d", lockID)
		return time.Since(seen.HeldAt)
	}
	// assertReports holds the lock for a moment and looks at its gap meanwhile and after.
	assertReports := func(t *testing.T, lockID int64, hold func(held func())) {
		t.Helper()
		before, _ := store.LeaderLockSight(lockID)
		hold(func() {
			time.Sleep(300 * time.Millisecond)
			assert.Less(t, gap(lockID), 100*time.Millisecond, "the lock is held")
		})
		time.Sleep(300 * time.Millisecond)
		assert.GreaterOrEqual(t, gap(lockID), 300*time.Millisecond, "nothing holds the lock")
		after, _ := store.LeaderLockSight(lockID)
		assert.Equal(t, before.Taken+1, after.Taken)
	}

	t.Run("DUR-056 a pass of RunWithAdvisoryLock", func(t *testing.T) {
		const lockID = lockSessionTestID + 1
		assertReports(t, lockID, func(held func()) {
			acquired, err := store.New(lockSessionPool(t, ctx, "", 0)).RunWithAdvisoryLock(ctx, lockID, func(context.Context) error {
				held()
				return nil
			})
			require.NoError(t, err)
			require.True(t, acquired)
		})
	})
	t.Run("DUR-056 the timer leader's session", func(t *testing.T) {
		assertReports(t, store.TimerLeaderLockID, func(held func()) {
			session, leader, err := store.LeadTimers(ctx, url)
			require.NoError(t, err)
			require.True(t, leader)
			held()
			require.NoError(t, session.Close(ctx))
		})
	})
	t.Run("DUR-056 the due run leader's session", func(t *testing.T) {
		assertReports(t, store.DueRunLeaderLockID, func(held func()) {
			session, leader, err := store.LeadDueRuns(ctx, url)
			require.NoError(t, err)
			require.True(t, leader)
			held()
			require.NoError(t, session.Close(ctx))
		})
	})
	t.Run("DUR-056 the outbox relay's session", func(t *testing.T) {
		assertReports(t, store.OutboxRelayLockID, func(held func()) {
			listener, err := store.DialOutboxListener(ctx, url)
			require.NoError(t, err)
			leader, err := listener.TryLead(ctx)
			require.NoError(t, err)
			require.True(t, leader)
			held()
			require.NoError(t, listener.Close(ctx))
		})
	})
	t.Run("DUR-056 a process that another one refused has seen a holder", func(t *testing.T) {
		const lockID = lockSessionTestID + 2
		holder, asker := store.New(lockSessionPool(t, ctx, "", 0)), store.New(lockSessionPool(t, ctx, "", 0))
		_, err := holder.RunWithAdvisoryLock(ctx, lockID, func(context.Context) error {
			acquired, err := asker.RunWithAdvisoryLock(ctx, lockID, func(context.Context) error { return nil })
			require.NoError(t, err)
			assert.False(t, acquired)
			return nil
		})
		require.NoError(t, err)
		assert.Less(t, gap(lockID), time.Second)
	})
}
