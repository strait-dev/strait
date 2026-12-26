//go:build integration

package store_test

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A server that connects as a role holding only what strait_grant_app_role gives
// can do everything it does while it runs, and nothing an owner can.
func TestGrantedAppRole(t *testing.T) {
	ctx := t.Context()

	// Roles and databases belong to the cluster, so the names are this test's own.
	// The database is migrated by the runner itself, as an installation's is.
	suffix := strings.ReplaceAll(uuid.NewString(), "-", "")[20:]
	role, database := "app_probe_"+suffix, "app_role_"+suffix
	_, err := testDB.Pool.Exec(ctx, "CREATE DATABASE "+database)
	require.NoError(t, err)
	ownerURL, err := url.Parse(testDB.ConnStr)
	require.NoError(t, err)
	ownerURL.Path = "/" + database
	migrate := store.MigrationOptions{DatabaseURL: ownerURL.String(), Mode: "auto", LockTimeout: 10 * time.Second}
	require.NoError(t, store.RunMigrations(ctx, migrate))
	ownerPool, err := pgxpool.New(ctx, ownerURL.String())
	require.NoError(t, err)
	t.Cleanup(ownerPool.Close)
	owner := func(query string, args ...any) {
		t.Helper()
		_, err := ownerPool.Exec(ctx, query, args...)
		require.NoError(t, err)
	}
	owner("CREATE ROLE " + role + " LOGIN PASSWORD 'probe' NOSUPERUSER NOBYPASSRLS")
	owner("SELECT strait_grant_app_role($1)", role)

	dsn := *ownerURL
	dsn.User = url.UserPassword(role, "probe")
	pool, err := pgxpool.New(ctx, dsn.String())
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	// The same role, on connections that ask for the platform scope as the
	// server's platform pool does.
	platformConfig, err := pgxpool.ParseConfig(dsn.String())
	require.NoError(t, err)
	platformConfig.ConnConfig.RuntimeParams["app.platform_scope"] = "on"
	platformPool, err := pgxpool.NewWithConfig(ctx, platformConfig)
	require.NoError(t, err)
	t.Cleanup(platformPool.Close)
	q := store.New(platformPool)
	system := store.NewSystemScope("test")

	exec := func(t *testing.T, query string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, query, args...)
		require.NoError(t, err, query)
	}
	exists := func(t *testing.T, table string) bool {
		t.Helper()
		var found bool
		require.NoError(t, ownerPool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, table).Scan(&found))
		return found
	}

	t.Run("it is no superuser and owns nothing", func(t *testing.T) {
		var superuser, bypassRLS bool
		var owned int
		require.NoError(t, pool.QueryRow(ctx, `
			SELECT rolsuper, rolbypassrls, (SELECT count(*) FROM pg_class WHERE relowner = r.oid)
			FROM pg_roles r WHERE rolname = current_user`).Scan(&superuser, &bypassRLS, &owned))
		assert.False(t, superuser)
		assert.False(t, bypassRLS)
		assert.Zero(t, owned)
	})

	t.Run("it validates the migrations", func(t *testing.T) {
		validate := migrate
		validate.DatabaseURL, validate.Mode = dsn.String(), "validate"
		require.NoError(t, store.RunMigrations(ctx, validate))
	})

	t.Run("it adds and prunes outbox partitions", func(t *testing.T) {
		old := time.Date(2020, 3, 1, 0, 0, 0, 0, time.UTC)
		require.NoError(t, q.EnsureOutboxPartitions(ctx, system, old, 1))
		require.True(t, exists(t, "event_outbox_p20200302"))

		dropped, err := q.PruneOutbox(ctx, system, old.AddDate(0, 1, 0), old.AddDate(0, 1, 0))

		require.NoError(t, err)
		assert.Equal(t, 2, dropped)
		assert.False(t, exists(t, "event_outbox_p20200302"))
	})

	t.Run("it adds and drops history partitions", func(t *testing.T) {
		require.NoError(t, q.EnsureOutboxHistoryPartitions(ctx, 30))
		later := time.Now().AddDate(0, 30, 0)
		name := fmt.Sprintf("enqueue_outbox_history_p%04d_%02d", later.Year(), later.Month())
		require.True(t, exists(t, name))

		dropped, err := q.DropPartitionIfEmptyWithTimeout(ctx, name, time.Second)

		require.NoError(t, err)
		assert.True(t, dropped)
		assert.False(t, exists(t, name))
	})

	// The journal days are made and dropped by the server's role, so they are tested here, in a database of their
	// own: the drop looks at every day.
	journalDay := func(d time.Time) string { return "workflow_run_steps_p" + d.Format("20060102") }
	journalRunOn := func(d time.Time) string { return domain.RetentionCutoffID(d.Add(time.Hour)).String() }
	journalPartitionOf := func(t *testing.T, runID string) string {
		t.Helper()
		var name string
		require.NoError(t, ownerPool.QueryRow(ctx,
			`SELECT DISTINCT tableoid::regclass::text FROM workflow_run_steps WHERE run_id = $1`, runID).Scan(&name))
		return name
	}
	saveStep := func(t *testing.T, runID string) {
		t.Helper()
		_, err := platformPool.Exec(ctx, journalRowSQL, runID, uuid.NewString())
		require.NoError(t, err)
	}

	t.Run("WFL-244 a step lands in the day partition of its run id, made ahead of time", func(t *testing.T) {
		d := time.Now().UTC().Truncate(24*time.Hour).AddDate(1, 0, 0)
		require.NoError(t, q.EnsureWorkflowJournalPartitions(ctx, system, d, 1))
		require.True(t, exists(t, journalDay(d)))
		require.True(t, exists(t, journalDay(d.AddDate(0, 0, 1))))

		run, next := journalRunOn(d), journalRunOn(d.AddDate(0, 0, 1))
		saveStep(t, run)
		saveStep(t, next)
		assert.Equal(t, journalDay(d), journalPartitionOf(t, run))
		assert.Equal(t, journalDay(d.AddDate(0, 0, 1)), journalPartitionOf(t, next))
		require.NoError(t, q.EnsureWorkflowJournalPartitions(ctx, system, d, 1), "a second pass changes nothing")
	})

	t.Run("WFL-244 a day whose rows already sit in the default partition is not made", func(t *testing.T) {
		d := time.Now().UTC().Truncate(24*time.Hour).AddDate(2, 0, 0)
		run := journalRunOn(d)
		saveStep(t, run)
		require.Equal(t, "workflow_run_steps_default", journalPartitionOf(t, run))

		require.NoError(t, q.EnsureWorkflowJournalPartitions(ctx, system, d, 0))
		assert.False(t, exists(t, journalDay(d)))
		assert.Equal(t, "workflow_run_steps_default", journalPartitionOf(t, run), "the row stays where it was")
	})

	t.Run("WFL-245 only an empty day that ended before the cutoff is dropped", func(t *testing.T) {
		d := time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)
		require.NoError(t, q.EnsureWorkflowJournalPartitions(ctx, system, d, 2))
		full := journalRunOn(d.AddDate(0, 0, 1))
		saveStep(t, full)

		// The cutoff is the end of the second day: the first is empty and ended, the second holds a row, the
		// third has not ended, and every day the migration made is later.
		dropped, err := q.DropEmptyWorkflowJournalPartitions(ctx, system, d.AddDate(0, 0, 2))
		require.NoError(t, err)
		assert.Equal(t, 1, dropped)
		assert.False(t, exists(t, journalDay(d)), "an empty day that ended is dropped")
		assert.True(t, exists(t, journalDay(d.AddDate(0, 0, 1))), "a day with a row stays")
		assert.True(t, exists(t, journalDay(d.AddDate(0, 0, 2))), "a day that has not ended stays")

		_, err = platformPool.Exec(ctx, `DELETE FROM workflow_run_steps WHERE run_id = $1`, full)
		require.NoError(t, err)
		dropped, err = q.DropEmptyWorkflowJournalPartitions(ctx, system, d.AddDate(0, 0, 2))
		require.NoError(t, err)
		assert.Equal(t, 1, dropped)
		assert.False(t, exists(t, journalDay(d.AddDate(0, 0, 1))), "the day goes once its last row is deleted")
	})

	t.Run("ACC-241 a new partition carries the policy of its table", func(t *testing.T) {
		d := time.Date(2003, 1, 1, 0, 0, 0, 0, time.UTC)
		require.NoError(t, q.EnsureWorkflowJournalPartitions(ctx, system, d, 0))
		require.NoError(t, q.EnsureOutboxPartitions(ctx, system, d, 0))
		run := journalRunOn(d)
		saveStep(t, run)

		count := func(db *pgxpool.Pool) (n int) {
			require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM "+journalDay(d)).Scan(&n))
			return n
		}
		assert.Equal(t, 1, count(platformPool), "the platform scope sees the row")
		assert.Zero(t, count(pool), "a session with no scope sees no row of the partition")
		tag, err := pool.Exec(ctx, "DELETE FROM "+journalDay(d))
		require.NoError(t, err)
		assert.Zero(t, tag.RowsAffected(), "a session with no scope deletes no row of the partition")

		// A session with no scope must not take the day for empty and drop it with its row.
		_, err = store.New(pool).DropEmptyWorkflowJournalPartitions(ctx, system, d.AddDate(0, 0, 1))
		require.NoError(t, err)
		require.True(t, exists(t, journalDay(d)))
		assert.Equal(t, 1, count(platformPool), "the row is still there")

		month := fmt.Sprintf("enqueue_outbox_history_p%04d_%02d", d.Year(), d.Month())
		_, err = pool.Exec(ctx, `SELECT enqueue_outbox_history_add_partition($1::date)`, d.Format(time.DateOnly))
		require.NoError(t, err)
		for _, name := range []string{journalDay(d), "event_outbox_p" + d.Format("20060102"), month} {
			var fenced bool
			require.NoError(t, ownerPool.QueryRow(ctx, `
				SELECT relrowsecurity AND relforcerowsecurity
				       AND EXISTS (SELECT 1 FROM pg_policy WHERE polrelid = c.oid)
				FROM pg_class c WHERE oid = to_regclass($1)`, name).Scan(&fenced))
			assert.True(t, fenced, name)
		}
	})

	// A day is made under an ACCESS EXCLUSIVE lock of the parent, and every save queues behind a lock that is waited
	// for: the make must give up in time when a long transaction holds the parent, or the saves wait as long as it.
	holdParent := func(t *testing.T, table string) func() {
		t.Helper()
		tx, err := ownerPool.Begin(ctx)
		require.NoError(t, err)
		// Released at the end of the test too, so a failed check leaves no lock that holds every later one.
		var once sync.Once
		release := func() { once.Do(func() { assert.NoError(t, tx.Rollback(context.WithoutCancel(ctx))) }) }
		t.Cleanup(release)
		_, err = tx.Exec(ctx, "LOCK TABLE "+table+" IN ACCESS SHARE MODE")
		require.NoError(t, err)
		return release
	}

	t.Run("WFL-245 a reader of another day does not stop the drop of an empty day", func(t *testing.T) {
		d := time.Date(2002, 1, 1, 0, 0, 0, 0, time.UTC)
		require.NoError(t, q.EnsureWorkflowJournalPartitions(ctx, system, d, 0))
		require.True(t, exists(t, journalDay(d)))
		// A long read of today's day, which the drop of a day of 2002 has no need to wait for.
		release := holdParent(t, journalDay(time.Now().UTC()))
		defer release()

		_, err := q.DropEmptyWorkflowJournalPartitions(ctx, system, d.AddDate(0, 0, 1))
		require.NoError(t, err)
		assert.False(t, exists(t, journalDay(d)), "the empty day is dropped while another day is read")
	})

	t.Run("WFL-252 a held journal lock makes the day wait in time and saves go on", func(t *testing.T) {
		d := time.Now().UTC().Truncate(24*time.Hour).AddDate(3, 0, 0)
		release := holdParent(t, "workflow_run_steps")

		ensureCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		started := time.Now()
		ensured := make(chan error, 1)
		go func() { ensured <- q.EnsureWorkflowJournalPartitions(ensureCtx, system, d, 0) }()

		// A save that comes while the make waits for the lock queues behind it no longer than the make waits.
		time.Sleep(200 * time.Millisecond)
		saveCtx, cancelSave := context.WithTimeout(ctx, 5*time.Second)
		defer cancelSave()
		_, err := platformPool.Exec(saveCtx, journalRowSQL,
			domain.RetentionCutoffID(time.Now().UTC().Add(time.Minute)).String(), uuid.NewString())
		require.NoError(t, err, "a save is not held behind the make")

		require.NoError(t, <-ensured, "a lock not had in time is no error")
		assert.Less(t, time.Since(started), 10*time.Second, "the make gives up on the lock in time")
		assert.False(t, exists(t, journalDay(d)), "the day is left for the next pass")

		release()
		require.NoError(t, q.EnsureWorkflowJournalPartitions(ctx, system, d, 0))
		assert.True(t, exists(t, journalDay(d)), "the next pass makes the day")
	})

	t.Run("WFL-252 a held outbox lock makes the day wait in time", func(t *testing.T) {
		d := time.Now().UTC().Truncate(24*time.Hour).AddDate(3, 1, 0)
		name := "event_outbox_p" + d.Format("20060102")
		release := holdParent(t, "event_outbox")

		ensureCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		started := time.Now()
		require.NoError(t, q.EnsureOutboxPartitions(ensureCtx, system, d, 0))
		assert.Less(t, time.Since(started), 10*time.Second, "the make gives up on the lock in time")
		assert.False(t, exists(t, name), "the day is left for the next pass")

		release()
		require.NoError(t, q.EnsureOutboxPartitions(ctx, system, d, 0))
		assert.True(t, exists(t, name), "the next pass makes the day")
	})

	t.Run("it rebuilds the indexes maintenance names", func(t *testing.T) {
		for _, index := range []string{
			"idx_runs_live", "idx_webhook_deliveries_pending_claim", "idx_runs_wake_due",
			"idx_runs_definition_created",
		} {
			require.NoError(t, q.ReindexIndexConcurrently(ctx, index), index)
		}
	})

	t.Run("it runs the queue", func(t *testing.T) {
		exec(t, `SELECT pgque.create_queue('probe')`)
		exec(t, `SELECT pgque.set_queue_config('probe', 'rotation_period', '1 microsecond')`)
		exec(t, `SELECT pgque.register_consumer('probe', 'c')`)
		// The engine rotates only past a consumer whose last tick began after every
		// transaction that was open when the queue switched. Snapshots see the whole
		// cluster, so a transaction another package holds open from before this
		// queue existed keeps the rotation back until it ends. Wait for that
		// precondition; the rotation assertion below is not retried.
		require.Eventually(t, func() bool {
			var settled bool
			err := pool.QueryRow(ctx, `SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint > queue_switch_step2
				FROM pgque.queue WHERE queue_name = 'probe'`).Scan(&settled)
			return err == nil && settled
		}, 30*time.Second, 25*time.Millisecond, "a transaction older than the queue stayed open")
		exec(t, `SELECT pgque.send('probe', 't', 'one'::text)`)
		exec(t, `SELECT pgque.send_batch('probe', 't', ARRAY['two']::text[])`)
		exec(t, `SELECT pgque.force_next_tick('probe')`)
		exec(t, `SELECT pgque.ticker('probe')`)
		exec(t, `SELECT pgque.ticker()`)

		rows, err := pool.Query(ctx, `SELECT batch_id FROM queue_receive('probe', 'c', 10)`)
		require.NoError(t, err)
		batches, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		require.NoError(t, err)
		require.NotEmpty(t, batches)
		exec(t, `SELECT pgque.ack($1)`, batches[0])
		exec(t, `SELECT queue_maint_retry_events()`)
		exec(t, `SELECT queue_purge_dead_letter(interval '7 days', 10)`)
		exec(t, `SELECT queue_release_parked(uuidv7(), '{}', 10)`)

		var before, after int
		current := `SELECT queue_cur_table FROM pgque.queue WHERE queue_name = 'probe'`
		require.NoError(t, pool.QueryRow(ctx, current).Scan(&before))
		exec(t, `SELECT pgque.force_next_tick('probe')`)
		exec(t, `SELECT pgque.ticker('probe')`)
		_, err = pool.Exec(ctx, `SELECT batch_id FROM pgque.receive('probe', 'c', 10)`)
		require.NoError(t, err)
		exec(t, `SELECT func_name FROM pgque.maint_operations()`)
		exec(t, `SELECT queue_maint_rotate_step2()`)
		exec(t, `SELECT queue_maint_rotate_step1('probe')`)
		require.NoError(t, pool.QueryRow(ctx, current).Scan(&after))
		assert.NotEqual(t, before, after, "the rotation truncated the next table")
	})

	t.Run("DB-078 it cannot remove a dead letter event inside the engine window", func(t *testing.T) {
		owner(`SELECT pgque.create_queue('dead')`)
		owner(`SELECT pgque.register_consumer('dead', 'c')`)
		for ev, age := range []time.Duration{time.Minute, store.SweepEngineWindow - time.Hour, store.SweepEngineWindow + time.Hour} {
			owner(`INSERT INTO pgque.dead_letter (dl_queue_id, dl_consumer_id, dl_time, ev_id, ev_time)
				SELECT q.queue_id, s.sub_consumer, now() - $1::interval, $2, now()
				FROM pgque.queue q JOIN pgque.subscription s ON s.sub_queue = q.queue_id
				WHERE q.queue_name = 'dead'`, age, ev)
		}
		kept := func(t *testing.T) []int64 {
			t.Helper()
			rows, err := pool.Query(ctx, `SELECT ev_id FROM pgque.dead_letter d JOIN pgque.queue q ON q.queue_id = d.dl_queue_id
				WHERE q.queue_name = 'dead' ORDER BY ev_id`)
			require.NoError(t, err)
			ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
			require.NoError(t, err)
			return ids
		}

		// The last interval sorts as seven days, and counted on the calendar it
		// reaches into the future.
		for _, age := range []string{"'0'::interval", "'-1 year'::interval", "NULL", "'-120 months 3607 days'::interval"} {
			exec(t, `SELECT queue_purge_dead_letter(`+age+`, 100)`)
			assert.Equal(t, []int64{0, 1}, kept(t), "after a purge of %s", age)
		}

		for _, query := range []string{
			`DELETE FROM pgque.dead_letter`,
			`SELECT pgque.dlq_purge('dead', '0')`,
			`SELECT pgque.dlq_replay(dl_id) FROM pgque.dead_letter`,
			`SELECT pgque.dlq_replay_all('dead')`,
			`SELECT pgque.unregister_consumer('dead', 'c')`,
			`SELECT pgque.unsubscribe('dead', 'c')`,
			`SELECT pgque.drop_queue('dead', true)`,
		} {
			_, err := pool.Exec(ctx, query)
			var pgErr *pgconn.PgError
			if assert.ErrorAs(t, err, &pgErr, query) {
				assert.Equal(t, "42501", pgErr.Code, "%s: %s", query, pgErr.Message)
			}
		}
		assert.Equal(t, []int64{0, 1}, kept(t))
	})

	t.Run("it appends to the Record and trims no other way", func(t *testing.T) {
		auditKey, err := store.DeriveAuditSigningKey("app-role-internal-secret")
		require.NoError(t, err)
		q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
		q.SetAuditSigningKey(auditKey)
		require.NoError(t, q.AppendAuditEvents(ctx, &domain.AuditEvent{
			ActorID: "system", ActorType: "system", Action: domain.AuditActionAuditChainVerified, ResourceType: "record",
		}))
		restricted, err := q.AuditEventsDMLRestricted(ctx)
		require.NoError(t, err)
		assert.True(t, restricted)
	})

	t.Run("DB-025 the platform scope comes from the connection, not the role", func(t *testing.T) {
		require.NoError(t, store.CheckPoolScope(ctx, store.PoolAPI, pool))
		require.NoError(t, store.CheckPoolScope(ctx, store.PoolDispatch, platformPool))
		require.ErrorIs(t, store.CheckPoolScope(ctx, store.PoolDispatch, pool), store.ErrPlatformScope)
		require.ErrorIs(t, store.CheckPoolScope(ctx, store.PoolAPI, platformPool), store.ErrPlatformScope)
	})

	// Naming a project holds a transaction to it, for reads and for writes, on a
	// platform connection too.
	t.Run("DB-025 a transaction that names a project is held to it", func(t *testing.T) {
		ownerQ := store.New(ownerPool)
		mine, other := uuid.Must(uuid.NewV7()).String(), uuid.Must(uuid.NewV7()).String()
		for _, id := range []string{mine, other} {
			require.NoError(t, ownerQ.CreateProject(ctx, &domain.Project{ID: id, Name: "probe"}))
			mustCreateRun(t, ctx, ownerQ, mustCreateJob(t, ctx, ownerQ, id))
		}
		projects := func(t *testing.T, db store.DBTX, table string) []string {
			t.Helper()
			rows, err := db.Query(ctx, "SELECT DISTINCT project_id::text FROM "+table)
			require.NoError(t, err)
			ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			return ids
		}

		tx, err := platformPool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		require.NoError(t, store.New(tx).SetProjectContext(ctx, mine))

		for _, table := range []string{"jobs", "runs"} {
			assert.Equal(t, []string{mine}, projects(t, tx, table), table)
			for _, query := range []string{
				"UPDATE " + table + " SET project_id = project_id WHERE project_id = $1",
				"DELETE FROM " + table + " WHERE project_id = $1",
			} {
				tag, err := tx.Exec(ctx, query, other)
				require.NoError(t, err, query)
				assert.Zero(t, tag.RowsAffected(), query)
			}
		}
		err = store.New(tx).CreateJob(ctx, baseJob(newID(), other))
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		assert.Equal(t, "42501", pgErr.Code, pgErr.Message)
		require.NoError(t, tx.Rollback(ctx))

		assert.ElementsMatch(t, []string{mine, other}, projects(t, platformPool, "jobs"), "the platform scope")
		assert.Empty(t, projects(t, pool, "jobs"), "a session with no scope reads nothing")
	})

	t.Run("the dashboard has a schema of its own", func(t *testing.T) {
		dashboard := "dash_probe_" + suffix
		owner("CREATE ROLE " + dashboard + " LOGIN PASSWORD 'probe' NOSUPERUSER NOBYPASSRLS")
		owner("SELECT strait_setup_dashboard_role($1)", dashboard)
		dashboardURL := *ownerURL
		dashboardURL.User = url.UserPassword(dashboard, "probe")
		dashboardPool, err := pgxpool.New(ctx, dashboardURL.String())
		require.NoError(t, err)
		t.Cleanup(dashboardPool.Close)

		_, err = dashboardPool.Exec(ctx, `CREATE TABLE account (id text)`)
		require.NoError(t, err)
		assert.True(t, exists(t, "strait_dashboard.account"), "its tables land in its schema")

		// A restored table can belong to the database owner. Running it again hands it back.
		owner(`CREATE TABLE strait_dashboard.session (id text)`)
		owner("SELECT strait_setup_dashboard_role($1)", dashboard)
		_, err = dashboardPool.Exec(ctx, `INSERT INTO session VALUES ('s')`)
		require.NoError(t, err)

		for _, query := range []string{
			`SELECT id FROM strait_dashboard.account`,
			`INSERT INTO strait_dashboard.session VALUES ('planted')`,
			`CREATE TABLE strait_dashboard.planted (id int)`,
			`SELECT strait_setup_dashboard_role('` + role + `')`,
		} {
			_, err := pool.Exec(ctx, query)
			var pgErr *pgconn.PgError
			if assert.ErrorAs(t, err, &pgErr, query) {
				assert.Equal(t, "42501", pgErr.Code, "%s: %s", query, pgErr.Message)
			}
		}

		names := func(query string) []string {
			rows, err := ownerPool.Query(ctx, query, dashboard)
			require.NoError(t, err)
			found, err := pgx.CollectRows(rows, pgx.RowTo[string])
			require.NoError(t, err)
			return found
		}
		assert.Empty(t, names(`
			SELECT c.oid::regclass::text FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast', 'strait_dashboard')
			  AND has_schema_privilege($1::name, n.oid, 'USAGE')
			  AND CASE
			        WHEN c.relkind = 'S' THEN has_sequence_privilege($1::name, c.oid, 'USAGE, SELECT, UPDATE')
			        WHEN c.relkind IN ('r', 'p', 'v', 'm', 'f') THEN
			          has_table_privilege($1::name, c.oid, 'SELECT, INSERT, UPDATE, DELETE, TRUNCATE')
			          OR has_any_column_privilege($1::name, c.oid, 'SELECT, INSERT, UPDATE')
			        ELSE false
			      END`), "relations the dashboard role can reach outside its schema")
		assert.Empty(t, names(`
			SELECT p.oid::regprocedure::text FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
			WHERE p.prosecdef AND n.nspname NOT IN ('pg_catalog', 'information_schema')
			  AND has_schema_privilege($1::name, n.oid, 'USAGE')
			  AND has_function_privilege($1::name, p.oid, 'EXECUTE')`),
			"functions the dashboard role can run with their owner's rights")
	})

	t.Run("it can do nothing an owner can", func(t *testing.T) {
		for _, query := range []string{
			`CREATE TABLE public.planted (id int)`,
			`CREATE FUNCTION pgque.planted() RETURNS int LANGUAGE sql AS 'SELECT 1'`,
			`DROP TABLE event_outbox_default`,
			`SELECT outbox_drop_partition('event_outbox_default')`,
			`SELECT outbox_drop_partition('runs')`,
			`DELETE FROM record_entries`,
			`UPDATE strait_migrations SET dirty = true`,
			`UPDATE pgque.queue SET queue_cur_table = 0`,
			`SELECT record_purge_project('` + uuid.Must(uuid.NewV7()).String() + `', 1)`,
			`SELECT strait_grant_app_role('` + role + `')`,
			`ALTER TABLE runs DISABLE ROW LEVEL SECURITY`,
		} {
			_, err := pool.Exec(ctx, query)
			var pgErr *pgconn.PgError
			if assert.ErrorAs(t, err, &pgErr, query) {
				assert.Equal(t, "42501", pgErr.Code, "%s: %s", query, pgErr.Message)
			}
		}
	})
}
