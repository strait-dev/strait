//go:build integration

package scheduler

import (
	"context"
	"net"
	"sort"
	"strconv"
	"testing"
	"time"

	"strait/internal/store"
	"strait/internal/testutil/netfault"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fastLeaderLiveness keeps the proportions of the real settings in a fraction of
// the time: a leader stops within 500ms and the server frees its lock between
// 1.8s and 2s after the network dies.
var fastLeaderLiveness = store.LockSessionLiveness{
	PingInterval: 200 * time.Millisecond,
	PingTimeout:  300 * time.Millisecond,
	Lease:        2 * time.Second,
}

func leaderPool(t *testing.T, ctx context.Context, connStr, host string, port uint16) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(connStr)
	require.NoError(t, err)
	cfg.MaxConns = 2
	if host != "" {
		cfg.ConnConfig.Host, cfg.ConnConfig.Port = host, port
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// Every loop that leads through an advisory lock is held to the same bound: when
// its session goes silent it stops, and the lock is free for another process
// once the server ends that session. The loops all call runWithOptionalAdvisoryLock
// with the store as their locker, which is what the table runs.
func TestTRIG034_EveryLeaderOnASilentSessionIsReplaced(t *testing.T) {
	ctx := context.Background()
	tdb := cleanSchedulerIntegrationDB(t, ctx)

	names := make([]string, 0, len(leaderLocks))
	for name := range leaderLocks {
		names = append(names, name)
	}
	sort.Strings(names)

	// Rows run in groups, so that the pools stay well under the server's limit.
	gate := make(chan struct{}, 5)
	for _, name := range names {
		lockID := leaderLocks[name]
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			gate <- struct{}{}
			defer func() { <-gate }()
			ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()

			host, portText, err := net.SplitHostPort(tdb.Pool.Config().ConnConfig.Host + ":" + strconv.Itoa(int(tdb.Pool.Config().ConnConfig.Port)))
			require.NoError(t, err)
			proxy, err := netfault.New(host + ":" + portText)
			require.NoError(t, err)
			t.Cleanup(proxy.Close)
			proxyHost, proxyPortText, err := net.SplitHostPort(proxy.Addr())
			require.NoError(t, err)
			proxyPort, err := strconv.ParseUint(proxyPortText, 10, 16)
			require.NoError(t, err)

			leader := store.New(leaderPool(t, ctx, tdb.ConnStr, proxyHost, uint16(proxyPort)))
			leader.SetLockSessionLiveness(fastLeaderLiveness)
			standby := store.New(leaderPool(t, ctx, tdb.ConnStr, "", 0))
			standby.SetLockSessionLiveness(fastLeaderLiveness)
			t.Cleanup(proxy.Refuse)

			leading := make(chan struct{})
			stopped := make(chan time.Time, 1)
			result := make(chan error, 1)
			go func() {
				_, err := runWithOptionalAdvisoryLock(ctx, leader, lockID, func(fnCtx context.Context) error {
					close(leading)
					<-fnCtx.Done()
					stopped <- time.Now()
					return fnCtx.Err()
				})
				result <- err
			}()
			<-leading

			acquired, err := runWithOptionalAdvisoryLock(ctx, standby, lockID, func(context.Context) error { return nil })
			require.NoError(t, err)
			require.False(t, acquired, "%s is held while the leader's session is healthy", name)

			cutAt := time.Now()
			proxy.Blackhole()

			select {
			case at := <-stopped:
				assert.Less(t, at.Sub(cutAt), fastLeaderLiveness.LeaderNoticesWithin()+time.Second)
			case <-time.After(10 * time.Second):
				require.FailNow(t, "the leader kept leading on a session nothing answers")
			}
			require.ErrorIs(t, <-result, store.ErrLockSessionLost)

			deadline := time.Now().Add(10 * time.Second)
			for {
				acquired, err = runWithOptionalAdvisoryLock(ctx, standby, lockID, func(context.Context) error { return nil })
				require.NoError(t, err)
				if acquired {
					break
				}
				require.True(t, time.Now().Before(deadline), "the standby never took %s", name)
				time.Sleep(100 * time.Millisecond)
			}
			assert.Less(t, time.Since(cutAt), fastLeaderLiveness.Lease+2*time.Second)
		})
	}
}
