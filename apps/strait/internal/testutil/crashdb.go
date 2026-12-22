//go:build integration || crash

package testutil

import (
	"context"
	"os/exec"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

// AsyncCrashDB is a database on its own container, started with the settings a crash needs:
// fsync on so that a flushed commit is a durable one, and a WAL writer that sleeps for its
// longest delay so that an asynchronous commit is still in memory when the container is killed.
type AsyncCrashDB struct {
	*TestDB
}

// StartAsyncCrashDB starts the database with the migrations applied. It ends with the test.
func StartAsyncCrashDB(t *testing.T, ctx context.Context, migrations string) *AsyncCrashDB {
	t.Helper()
	t.Setenv("STRAIT_TEST_POSTGRES_ARGS", "fsync=on wal_writer_delay=10000ms wal_level=replica")
	t.Setenv("STRAIT_TEST_FRESH_CONTAINER", "1")
	db, err := SetupFreshTestDB(ctx, migrations)
	require.NoError(t, err)
	c := &AsyncCrashDB{TestDB: db}
	t.Cleanup(func() {
		c.Pool.Close()
		_ = c.Container.Terminate(context.Background())
	})
	return c
}

// Crash kills the database server the way a power cut does, with no shutdown checkpoint and no
// flush of the WAL buffers, restarts it, and gives Pool a new pool on the recovered database.
func (c *AsyncCrashDB) Crash(t *testing.T, ctx context.Context) {
	t.Helper()
	c.Pool.Close()
	id := c.Container.GetContainerID()
	out, err := exec.CommandContext(ctx, "docker", "kill", "--signal=KILL", id).CombinedOutput()
	require.NoError(t, err, string(out))
	require.NoError(t, c.Container.Start(ctx))

	connStr, err := c.Container.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		pool, err := pgxpool.New(ctx, connStr)
		if err != nil {
			return false
		}
		if err := pool.Ping(ctx); err != nil {
			pool.Close()
			return false
		}
		c.Pool = pool
		return true
	}, 60*time.Second, 250*time.Millisecond, "the database recovers after the kill")
}
