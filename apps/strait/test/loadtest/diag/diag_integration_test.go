//go:build integration

package diag

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"strait/internal/testutil"
)

// startStatsPostgres runs a Postgres with pg_stat_statements preloaded and the
// extension created in the postgres database only, the way the system bench
// runs it, and returns the DSNs of that database and of an app database.
func startStatsPostgres(t *testing.T) (appDSN, adminDSN string) {
	t.Helper()
	ctx := context.Background()
	container, err := postgres.Run(ctx, testutil.PostgresImage,
		postgres.WithDatabase("postgres"),
		postgres.WithUsername("bench"),
		postgres.WithPassword("bench"),
		testcontainers.WithCmd("postgres",
			"-c", "shared_preload_libraries=pg_stat_statements",
			"-c", "pg_stat_statements.track=all",
			"-c", "fsync=off"),
		// The image starts Postgres twice (initialization, then the real server).
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(180*time.Second)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = container.Terminate(context.Background()) })
	adminDSN, err = container.ConnectionString(ctx, "sslmode=disable")
	require.NoError(t, err)

	admin, err := pgx.Connect(ctx, adminDSN)
	require.NoError(t, err)
	defer func() { _ = admin.Close(ctx) }()
	_, err = admin.Exec(ctx, "CREATE EXTENSION pg_stat_statements")
	require.NoError(t, err)
	_, err = admin.Exec(ctx, "CREATE DATABASE app")
	require.NoError(t, err)
	appDSN = strings.Replace(adminDSN, "/postgres?", "/app?", 1)
	require.NotEqual(t, adminDSN, appDSN)

	app, err := pgx.Connect(ctx, appDSN)
	require.NoError(t, err)
	defer func() { _ = app.Close(ctx) }()
	_, err = app.Exec(ctx, "CREATE TABLE t (id int PRIMARY KEY, v int NOT NULL DEFAULT 0)")
	require.NoError(t, err)
	_, err = app.Exec(ctx, "INSERT INTO t (id) VALUES (1)")
	require.NoError(t, err)
	return appDSN, adminDSN
}

func TestSessionRecordsLockWaitsAndStatementsPerRun(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	appDSN, adminDSN := startStatsPostgres(t)

	session, err := Start(ctx, Config{DSN: appDSN, StatementsDSN: adminDSN, SampleEvery: 10 * time.Millisecond})
	require.NoError(t, err)

	holder, err := pgx.Connect(ctx, appDSN)
	require.NoError(t, err)
	defer func() { _ = holder.Close(ctx) }()
	waiter, err := pgx.Connect(ctx, appDSN)
	require.NoError(t, err)
	defer func() { _ = waiter.Close(ctx) }()

	// The holder keeps the row lock in an open transaction; the waiter's update
	// blocks behind it until the holder commits.
	tx, err := holder.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "UPDATE t SET v = v + 1 WHERE id = 1")
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		_, err := waiter.Exec(ctx, "UPDATE t SET v = v + 10 WHERE id = 1")
		done <- err
	}()
	time.Sleep(500 * time.Millisecond)
	require.NoError(t, tx.Commit(ctx))
	require.NoError(t, <-done)

	const runs = 20
	for i := range runs {
		_, err := holder.Exec(ctx, fmt.Sprintf("INSERT INTO t (id) VALUES (%d)", 100+i))
		require.NoError(t, err)
	}

	report, err := session.Stop(ctx, runs)
	require.NoError(t, err)
	assert.Empty(t, report.Profiles, "no pprof URL, no profiles")
	assert.Equal(t, "app", report.Database)

	var lockKey string
	for _, row := range report.Waits.Waits {
		if strings.HasPrefix(row.Key, "Lock:") {
			lockKey = row.Key
		}
	}
	assert.NotEmpty(t, lockKey, "waits: %+v", report.Waits.Waits)
	require.NotEmpty(t, report.Waits.LockWaits)
	assert.Contains(t, report.Waits.LockWaits[0].Text, "UPDATE t SET v = v + 10")
	assert.Contains(t, report.Waits.LockWaits[0].Text, "blocked by")
	assert.Contains(t, report.Waits.LockWaits[0].Text, "idle in transaction")
	assert.Positive(t, report.Waits.States["idle in transaction"])

	byShape := map[string]ShapeRow{}
	for _, row := range Shapes(report.Statements) {
		byShape[row.Shape] = row
	}
	require.Contains(t, byShape, "INSERT t")
	assert.Equal(t, int64(runs), byShape["INSERT t"].Calls)
	assert.InDelta(t, 1.0, byShape["INSERT t"].CallsPerRun, 1e-9)
	for _, st := range report.Statements {
		assert.NotContains(t, st.Query, Marker, "diag's own queries are left out")
		assert.NotContains(t, st.Query, "pg_stat_activity")
	}
	assert.Empty(t, report.Notes)
}

func TestSessionNotesAMissingStatementsView(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	appDSN, _ := startStatsPostgres(t)

	// The app database has no pg_stat_statements: the window is still recorded.
	session, err := Start(ctx, Config{DSN: appDSN, StatementsDSN: appDSN, SampleEvery: 10 * time.Millisecond})
	require.NoError(t, err)
	time.Sleep(50 * time.Millisecond)
	report, err := session.Stop(ctx, 1)
	require.NoError(t, err)
	assert.Empty(t, report.Statements)
	require.NotEmpty(t, report.Notes)
	assert.Contains(t, report.Notes[0], "pg_stat_statements")
	assert.Positive(t, report.Waits.Ticks)
}
