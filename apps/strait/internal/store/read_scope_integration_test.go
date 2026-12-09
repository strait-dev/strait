//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rlsPool is a pool of one connection that row level security applies to, so
// every statement of a test reuses the connection the one before it left behind.
func rlsPool(t *testing.T, ctx context.Context, tracer pgx.QueryTracer, mode pgx.QueryExecMode) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(testDB.ConnStr)
	require.NoError(t, err)
	cfg.MaxConns = 1
	cfg.ConnConfig.DefaultQueryExecMode = mode
	cfg.ConnConfig.Tracer = tracer
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `SET ROLE strait_app`)
		return err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

// A read scope runs each statement without a request transaction. Row level
// security must hold every one of them to the project, and nothing may stay on
// the pooled connection for its next user. The simple protocol is what a pool
// behind a transaction-mode pooler uses.
func TestReadScope_DB090_DB091(t *testing.T) {
	for name, mode := range map[string]pgx.QueryExecMode{
		"prepared statements": pgx.QueryExecModeCacheStatement,
		"simple protocol":     pgx.QueryExecModeSimpleProtocol,
	} {
		t.Run(name, func(t *testing.T) { testReadScope(t, mode) })
	}
}

func testReadScope(t *testing.T, mode pgx.QueryExecMode) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, testDB.CleanTables(ctx))

	admin := store.New(testDB.Pool)
	projectA, projectB := testutil.ID("read-scope-a"), testutil.ID("read-scope-b")
	for _, id := range []string{projectA, projectB} {
		require.NoError(t, admin.CreateProject(ctx, &domain.Project{ID: id, OrgID: "org-read-scope", Name: id}))
	}
	jobA := testutil.MustCreateJob(t, ctx, admin, &testutil.JobOpts{ProjectID: &projectA})
	jobB := testutil.MustCreateJob(t, ctx, admin, &testutil.JobOpts{ProjectID: &projectB})

	counter := &testutil.RoundTrips{}
	pool := rlsPool(t, ctx, counter, mode)
	q := store.NewWithContextRouting(pool)
	db := store.RoutedDBForTest(q)
	scoped, _ := store.ContextWithReadScope(ctx, projectA, time.Second)

	visibleProjects := func(t *testing.T, ctx context.Context) []string {
		t.Helper()
		rows, err := db.Query(ctx, `SELECT DISTINCT project_id::text FROM jobs ORDER BY 1`)
		require.NoError(t, err)
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		return ids
	}

	t.Run("DB-089 a query is held to the scope's project in one round trip", func(t *testing.T) {
		// The first call prepares the statements on the connection.
		visibleProjects(t, scoped)
		counter.Reset()
		assert.Equal(t, []string{projectA}, visibleProjects(t, scoped))
		assert.EqualValues(t, 1, counter.Count())
	})

	t.Run("DB-098 a read moved to another pool is held to the same project there", func(t *testing.T) {
		otherCounter := &testutil.RoundTrips{}
		other := rlsPool(t, ctx, otherCounter, mode)
		moved := store.ContextReadingFrom(scoped, other)
		visibleProjects(t, moved)
		otherCounter.Reset()
		counter.Reset()

		assert.Equal(t, []string{projectA}, visibleProjects(t, moved))
		_, err := q.GetJob(moved, jobB.ID)
		require.ErrorIs(t, err, store.ErrJobNotFound)
		require.NoError(t, store.WithTx(moved, db.(store.TxBeginner), func(tx *store.Queries) error {
			_, err := tx.GetJob(moved, jobA.ID)
			return err
		}))
		assert.Zero(t, counter.Count(), "the pool the store was built on is not used")
		assert.Positive(t, otherCounter.Count())

		plain := store.ContextReadingFrom(ctx, other)
		assert.Equal(t, ctx, plain, "a context with no read scope is left as it is")
	})

	t.Run("DB-089 a row read is held to the scope's project", func(t *testing.T) {
		got, err := q.GetJob(scoped, jobA.ID)
		require.NoError(t, err)
		assert.Equal(t, projectA, got.ProjectID)

		_, err = q.GetJob(scoped, jobB.ID)
		assert.ErrorIs(t, err, store.ErrJobNotFound)
	})

	t.Run("DB-089 a write is held to the scope's project and commits", func(t *testing.T) {
		tag, err := db.Exec(scoped, `UPDATE jobs SET description = 'read scope'`)
		require.NoError(t, err)
		assert.EqualValues(t, 1, tag.RowsAffected())

		var described int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT COUNT(*) FROM jobs WHERE description = 'read scope'`).Scan(&described))
		assert.Equal(t, 1, described)
	})

	t.Run("DB-089 a transaction opened under the scope is held to the project", func(t *testing.T) {
		err := q.RunInTx(scoped, func(ctx context.Context, tx *store.Queries) error {
			_, err := tx.GetJob(ctx, jobB.ID)
			require.ErrorIs(t, err, store.ErrJobNotFound)
			assert.Equal(t, []string{projectA}, visibleProjects(t, ctx))
			return nil
		})
		require.NoError(t, err)
	})

	t.Run("DB-090 nothing stays on the pooled connection", func(t *testing.T) {
		visibleProjects(t, scoped)
		var setting string
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT COALESCE(current_setting('app.current_project_id', true), '')`).Scan(&setting))
		assert.Empty(t, setting)
		assert.Empty(t, visibleProjects(t, ctx), "the next user of the connection has no scope")
	})

	t.Run("DB-090 detached work leaves the scope", func(t *testing.T) {
		counter.Reset()
		assert.Empty(t, visibleProjects(t, store.ContextWithoutTx(scoped)), "a plain pool names no project")
		assert.EqualValues(t, 1, counter.Count())
	})

	t.Run("DB-025 a read with no project sees nothing", func(t *testing.T) {
		unnamed, _ := store.ContextWithReadScope(store.PlatformContext(ctx, store.PlatformScheduler), "", time.Second)
		assert.Empty(t, visibleProjects(t, unnamed))
		_, err := q.GetJob(unnamed, jobA.ID)
		assert.ErrorIs(t, err, store.ErrJobNotFound)
	})

	t.Run("DB-090 the project context cannot be changed without a transaction", func(t *testing.T) {
		require.ErrorIs(t, q.SetProjectContext(scoped, projectB), store.ErrReadScopeFixed)
		require.ErrorIs(t, q.EnterPlatformScope(scoped), store.ErrReadScopeFixed)
		assert.Equal(t, []string{projectA}, visibleProjects(t, scoped))
	})

	t.Run("DB-090 a transaction opened under the scope may change its own project", func(t *testing.T) {
		require.NoError(t, store.WithTx(scoped, db.(store.TxBeginner), func(tx *store.Queries) error {
			if err := tx.SetProjectContext(scoped, projectB); err != nil {
				return err
			}
			_, err := tx.GetJob(scoped, jobB.ID)
			return err
		}))
		assert.Equal(t, []string{projectA}, visibleProjects(t, scoped), "the scope keeps its project")
	})

	t.Run("DB-089 a scope across projects is an explicit step", func(t *testing.T) {
		across, ok := store.ContextAcrossProjects(scoped)
		require.True(t, ok)
		assert.ElementsMatch(t, []string{projectA, projectB}, visibleProjects(t, across))
		assert.Equal(t, []string{projectA}, visibleProjects(t, scoped))

		_, ok = store.ContextAcrossProjects(ctx)
		assert.False(t, ok, "a context with no read scope has nothing to widen")
	})

	t.Run("DB-089 errors reach the caller and the connection stays usable", func(t *testing.T) {
		var pgErr *pgconn.PgError

		// The second row fails, after the first has reached the caller.
		rows, err := db.Query(scoped, `SELECT 1/(2-g) FROM generate_series(1, 3) g`)
		if err == nil {
			_, err = pgx.CollectRows(rows, pgx.RowTo[int])
		}
		require.ErrorAs(t, err, &pgErr)
		assert.Equal(t, "22012", pgErr.Code)

		var n int
		err = db.QueryRow(scoped, `SELECT n FROM no_such_table`).Scan(&n)
		require.ErrorAs(t, err, &pgErr)
		assert.Equal(t, "42P01", pgErr.Code)

		_, err = db.Exec(scoped, `SELECT 1/0`)
		require.ErrorAs(t, err, &pgErr)

		err = db.QueryRow(scoped, `SELECT 1 WHERE false`).Scan(&n)
		require.ErrorIs(t, err, pgx.ErrNoRows)

		assert.Equal(t, []string{projectA}, visibleProjects(t, scoped))
	})

	t.Run("DB-091 a saturated pool is reported within the acquire budget", func(t *testing.T) {
		held, err := pool.Acquire(ctx)
		require.NoError(t, err)
		defer held.Release()

		short, reads := store.ContextWithReadScope(ctx, projectA, 50*time.Millisecond)
		started := time.Now()
		_, err = q.GetJob(short, jobA.ID)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Less(t, time.Since(started), 5*time.Second)
		assert.True(t, reads.Saturated())
	})
}

// On a path's scoped pool the reads of a request stay on its own pool, and a
// read that has been widened to the organization runs on the platform pool.
func TestReadScopeOnAScopedPool(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, testDB.CleanTables(ctx))

	admin := store.New(testDB.Pool)
	projectA, projectB := testutil.ID("scoped-read-a"), testutil.ID("scoped-read-b")
	for _, id := range []string{projectA, projectB} {
		require.NoError(t, admin.CreateProject(ctx, &domain.Project{ID: id, OrgID: "org-scoped-read", Name: id}))
		testutil.MustCreateJob(t, ctx, admin, &testutil.JobOpts{ProjectID: &id})
	}

	ownTrips, platformTrips := &testutil.RoundTrips{}, &testutil.RoundTrips{}
	own := rlsPool(t, ctx, ownTrips, pgx.QueryExecModeCacheStatement)
	platformConfig := own.Config()
	platformConfig.ConnConfig.RuntimeParams["app.platform_scope"] = "on"
	platformConfig.ConnConfig.Tracer = platformTrips
	platform, err := pgxpool.NewWithConfig(ctx, platformConfig)
	require.NoError(t, err)
	t.Cleanup(platform.Close)

	db := store.RoutedDBForTest(store.NewWithContextRouting(store.NewScopedPool(own, platform, true)))
	scoped, _ := store.ContextWithReadScope(ctx, projectA, time.Second)
	across, ok := store.ContextAcrossProjects(scoped)
	require.True(t, ok)

	visible := func(t *testing.T, ctx context.Context) []string {
		t.Helper()
		rows, err := db.Query(ctx, `SELECT DISTINCT project_id::text FROM jobs ORDER BY 1`)
		require.NoError(t, err)
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		require.NoError(t, err)
		return ids
	}
	// Prepare the statements on both connections.
	visible(t, scoped)
	visible(t, across)

	for _, tc := range []struct {
		name          string
		ctx           context.Context //nolint:containedctx // the context is the input under test
		want          []string
		own, platform int64
	}{
		{name: "DB-025 a request reads its project on its own pool", ctx: scoped, want: []string{projectA}, own: 1},
		{name: "DB-025 an organization read runs on the platform pool", ctx: across, want: []string{projectA, projectB}, platform: 1},
		{name: "DB-025 detached work keeps the request's project", ctx: store.ContextWithoutTx(scoped), want: []string{projectA}, own: 1},
		{name: "DB-025 no scope reaches nothing", ctx: ctx, want: []string{}, own: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ownTrips.Reset()
			platformTrips.Reset()
			assert.ElementsMatch(t, tc.want, visible(t, tc.ctx))
			assert.Equal(t, tc.own, ownTrips.Count(), "round trips on the path's pool")
			assert.Equal(t, tc.platform, platformTrips.Count(), "round trips on the platform pool")
		})
	}

	t.Run("DB-025 a transaction of an organization read spans projects", func(t *testing.T) {
		require.NoError(t, store.WithTx(across, db.(store.TxBeginner), func(tx *store.Queries) error {
			rows, err := store.RoutedDBForTest(tx).Query(across, `SELECT DISTINCT project_id::text FROM jobs`)
			if err != nil {
				return err
			}
			ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
			assert.ElementsMatch(t, []string{projectA, projectB}, ids)
			return err
		}))
		assert.Equal(t, []string{projectA}, visible(t, scoped))
	})
}

// A malformed id still answers "invalid" when the statement travels in the
// batch of a read scope.
func TestReadScopeReportsMalformedIDs(t *testing.T) {
	ctx := context.Background()
	projectID := testutil.ID("read-scope-malformed")
	db := store.RoutedDBForTest(store.NewWithContextRouting(rlsPool(t, ctx, store.RefusalTracer{}, pgx.QueryExecModeCacheStatement)))

	for _, tt := range []struct {
		name string
		sql  string
		arg  any
	}{
		{name: "REST-181 refused by the server", sql: `SELECT id::text FROM jobs WHERE id = $1`, arg: "not-a-uuid"},
		{name: "REST-181 refused before it is sent", sql: `SELECT id::text FROM jobs WHERE id = ANY($1::uuid[])`, arg: []string{"not-a-uuid"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			reporting, refusals := store.ContextWithRefusals(ctx)
			scoped, _ := store.ContextWithReadScope(reporting, projectID, time.Second)

			var id string
			err := db.QueryRow(scoped, tt.sql, tt.arg).Scan(&id)
			require.Error(t, err)
			assert.Equal(t, store.RefusalMalformedID, refusals.Reason(), "the malformed id was not recorded: %v", err)
		})
	}
}
