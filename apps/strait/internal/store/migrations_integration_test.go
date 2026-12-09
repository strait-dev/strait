//go:build integration

package store_test

import (
	"context"
	"fmt"
	"io/fs"
	"net/url"
	"sort"
	"regexp"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"strait/internal/store"
	"strait/internal/testutil"
	"strait/migrations"

	"github.com/golang-migrate/migrate/v4/database"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// blankDatabase creates an empty database on the shared test server and returns
// a pool and the connection string for it. The database is dropped with the test.
func blankDatabase(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	ctx := context.Background()
	name := fmt.Sprintf("mig_%d", time.Now().UnixNano())
	_, err := testDB.Pool.Exec(ctx, `CREATE DATABASE `+name)
	require.NoError(t, err)

	u, err := url.Parse(testDB.ConnStr)
	require.NoError(t, err)
	u.Path = "/" + name
	connStr := u.String()

	pool, err := pgxpool.New(ctx, connStr)
	require.NoError(t, err)
	t.Cleanup(func() {
		pool.Close()
		_, _ = testDB.Pool.Exec(context.Background(), `DROP DATABASE IF EXISTS `+name+` WITH (FORCE)`)
	})
	return pool, connStr
}

func migrationOptions(connStr, mode string, src fs.FS) store.MigrationOptions {
	return store.MigrationOptions{DatabaseURL: connStr, Mode: mode, LockTimeout: 30 * time.Second, Source: src}
}

// migrationSource builds an in-memory migration directory. Each entry is the up
// file content keyed by its stem, for example "000001_create_a".
func migrationSource(files map[string]string) fstest.MapFS {
	src := fstest.MapFS{}
	for stem, up := range files {
		src[stem+".up.sql"] = &fstest.MapFile{Data: []byte(up)}
		src[stem+".down.sql"] = &fstest.MapFile{Data: []byte("SELECT 1;")}
	}
	return src
}

func recordedMigration(t *testing.T, pool *pgxpool.Pool) (version int64, dirty bool) {
	t.Helper()
	require.NoError(t, pool.QueryRow(context.Background(),
		`SELECT version, dirty FROM `+store.MigrationsTable).Scan(&version, &dirty))
	return version, dirty
}

func tableExists(t *testing.T, pool *pgxpool.Pool, qualified string) bool {
	t.Helper()
	var exists bool
	require.NoError(t, pool.QueryRow(context.Background(), `SELECT to_regclass($1) IS NOT NULL`, qualified).Scan(&exists))
	return exists
}

// columnSignature is a stable description of every column in the named schemas.
func columnSignature(t *testing.T, pool *pgxpool.Pool, schemas ...string) string {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT table_schema || '.' || table_name || '.' || column_name || ':' || data_type || ':' || is_nullable || ':' || COALESCE(column_default, '')
		FROM information_schema.columns
		WHERE table_schema = ANY($1)
		ORDER BY 1`, schemas)
	require.NoError(t, err)
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		lines = append(lines, line)
	}
	require.NoError(t, rows.Err())
	return strings.Join(lines, "\n")
}

// embeddedUpTo returns the embedded migrations with a version at or below max.
func embeddedUpTo(t *testing.T, max uint) fstest.MapFS {
	t.Helper()
	files, err := store.MigrationFiles(nil)
	require.NoError(t, err)
	src := fstest.MapFS{}
	for _, f := range files {
		if f.Version > max {
			continue
		}
		for _, suffix := range []string{".up.sql", ".down.sql"} {
			data, err := fs.ReadFile(migrations.FS, f.Name+suffix)
			if err != nil {
				continue
			}
			src[f.Name+suffix] = &fstest.MapFile{Data: data}
		}
	}
	return src
}

const pgqueVendorVersion = 1

// pgqueObjectChange matches a statement that creates, alters, drops, comments on, grants on or
// empties an object of the pgque schema. A function of another schema that calls a pgque function
// changes none of its objects, so it does not match.
var pgqueObjectChange = regexp.MustCompile(
	`(?is)\b(create|alter|drop|comment\s+on|grant|revoke|truncate)\b[^;$]*?\bpgque\s*\.`)

// changesPgqueObjects reports whether the migration body holds a statement of that kind.
func changesPgqueObjects(body string) bool {
	return pgqueObjectChange.MatchString(body)
}

func TestDBFullDeploy(t *testing.T) {
	ctx := context.Background()
	pool, connStr := blankDatabase(t)

	files, err := store.MigrationFiles(nil)
	require.NoError(t, err)
	require.NotEmpty(t, files)
	last := files[len(files)-1]

	t.Run("DB-060 the vendored PgQue snapshot installs in its own step and later migrations never alter its tables", func(t *testing.T) {
		var vendorStem string
		for _, f := range files {
			body, err := fs.ReadFile(migrations.FS, f.Path)
			require.NoError(t, err)
			touches := changesPgqueObjects(string(body))
			if f.Version == pgqueVendorVersion {
				vendorStem = f.Name
				require.True(t, touches, "%s is the PgQue install", f.Name)
				continue
			}
			assert.False(t, touches, "%s must not create, alter, or drop PgQue objects", f.Name)
		}
		require.Equal(t, "000001_extensions_pgque", vendorStem)

		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, embeddedUpTo(t, pgqueVendorVersion))))
		afterInstall := columnSignature(t, pool, "pgque")
		require.NotEmpty(t, afterInstall, "the PgQue schema exists after its install step")

		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, nil)))
		assert.Equal(t, afterInstall, columnSignature(t, pool, "pgque"), "every later migration left the PgQue tables as installed")
	})

	t.Run("DB-062 a fresh database applies the full deploy order and a second run changes nothing", func(t *testing.T) {
		for _, qualified := range []string{"public.jobs", "public.runs", "public.strait_pgque_routes", "pgque.queue", "pgque.event_template"} {
			assert.True(t, tableExists(t, pool, qualified), "%s exists after the deploy", qualified)
		}
		var schemas []string
		rows, err := pool.Query(ctx, `SELECT schema_name FROM information_schema.schemata WHERE schema_name IN ('public', 'pgque') ORDER BY 1`)
		require.NoError(t, err)
		for rows.Next() {
			var name string
			require.NoError(t, rows.Scan(&name))
			schemas = append(schemas, name)
		}
		rows.Close()
		assert.Equal(t, []string{"pgque", "public"}, schemas)

		before := columnSignature(t, pool, "public", "pgque")
		versionBefore, _ := recordedMigration(t, pool)

		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, nil)))

		versionAfter, dirty := recordedMigration(t, pool)
		assert.Equal(t, versionBefore, versionAfter)
		assert.False(t, dirty)
		assert.Equal(t, before, columnSignature(t, pool, "public", "pgque"), "a second run changed no table or column")
	})

	t.Run("DB-066 the recorded version equals the last migration file and the database is clean", func(t *testing.T) {
		version, dirty := recordedMigration(t, pool)
		assert.Equal(t, int64(last.Version), version, "recorded version must be %s", last.Name)
		assert.False(t, dirty)

		versions := make([]int, 0, len(files))
		for _, f := range files {
			versions = append(versions, int(f.Version))
		}
		assert.True(t, sort.IntsAreSorted(versions))
		assert.Len(t, fileSet(versions), len(versions), "no two migration files share a version")

		q := store.New(pool)
		require.NoError(t, q.CheckMigrationState(ctx, nil))
	})
}

func fileSet(versions []int) map[int]struct{} {
	set := make(map[int]struct{}, len(versions))
	for _, v := range versions {
		set[v] = struct{}{}
	}
	return set
}

func TestDB063MigrationOrderPgQue(t *testing.T) {
	t.Run("DB-063 a step that needs PgQue before its install fails clearly, stops the runner, and leaves nothing half applied", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		src := migrationSource(map[string]string{
			"000001_before_pgque":   `CREATE TABLE before_pgque (id int);`,
			"000002_needs_pgque":    `CREATE TABLE needs_pgque_marker (id int); INSERT INTO pgque.queue (queue_name) VALUES ('early');`,
			"000003_after_the_stop": `CREATE TABLE after_the_stop (id int);`,
		})

		err := store.RunMigrations(context.Background(), migrationOptions(connStr, store.MigrationModeAuto, src))

		require.Error(t, err)
		assert.Contains(t, err.Error(), "000002_needs_pgque", "the error names the migration that needs PgQue")
		assert.Contains(t, strings.ToLower(err.Error()), "pgque", "and says what is missing")
		assert.True(t, tableExists(t, pool, "before_pgque"), "the step before stays applied")
		assert.False(t, tableExists(t, pool, "needs_pgque_marker"), "nothing of the failed step is left")
		assert.False(t, tableExists(t, pool, "after_the_stop"), "the runner stopped at the failure")
		version, dirty := recordedMigration(t, pool)
		assert.Equal(t, int64(1), version)
		assert.False(t, dirty)
	})
}

func TestDB064FailedMigrationRollsBackAsAWhole(t *testing.T) {
	ctx := context.Background()

	t.Run("DB-064 a file whose third statement fails leaves none of it, keeps the version, and a fixed file applies on rerun", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		broken := migrationSource(map[string]string{
			"000001_base":  `CREATE TABLE base (id int);`,
			"000002_third": `CREATE TABLE half_one (id int); CREATE TABLE half_two (id int); SELECT 1 / 0;`,
		})

		err := store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, broken))

		require.Error(t, err)
		assert.Contains(t, err.Error(), "000002_third")
		assert.False(t, tableExists(t, pool, "half_one"), "the first statement of the file was rolled back")
		assert.False(t, tableExists(t, pool, "half_two"), "the second statement of the file was rolled back")
		version, dirty := recordedMigration(t, pool)
		assert.Equal(t, int64(1), version, "the recorded version did not advance")
		assert.False(t, dirty)

		fixed := migrationSource(map[string]string{
			"000001_base":  `CREATE TABLE base (id int);`,
			"000002_third": `CREATE TABLE half_one (id int); CREATE TABLE half_two (id int); SELECT 1;`,
		})
		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, fixed)))
		assert.True(t, tableExists(t, pool, "half_one"))
		assert.True(t, tableExists(t, pool, "half_two"))
		version, dirty = recordedMigration(t, pool)
		assert.Equal(t, int64(2), version)
		assert.False(t, dirty)
	})

	t.Run("DB-064 a file that cannot run in one transaction keeps the dirty marker and the next run refuses", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		_, err := pool.Exec(ctx, `CREATE TABLE dup (v int); INSERT INTO dup VALUES (1), (1);`)
		require.NoError(t, err)
		src := migrationSource(map[string]string{
			"000001_noop":         `SELECT 1;`,
			"000002_unique_index": `CREATE UNIQUE INDEX CONCURRENTLY dup_v_key ON dup (v);`,
		})

		err = store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, src))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "000002_unique_index")
		version, dirty := recordedMigration(t, pool)
		assert.Equal(t, int64(2), version)
		assert.True(t, dirty, "a file that can partly apply is left for an operator")

		err = store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, src))
		require.ErrorIs(t, err, store.ErrMigrationDirty)
		assert.Contains(t, err.Error(), "2")
	})
}

func TestDB065ConcurrentMigrators(t *testing.T) {
	t.Run("DB-065 two instances migrating at once apply each migration exactly once without a duplicate-object error", func(t *testing.T) {
		const migrationCount = 8
		files := make(map[string]string, migrationCount)
		for i := 1; i <= migrationCount; i++ {
			// No IF NOT EXISTS: a second application of any file fails.
			files[fmt.Sprintf("%06d_create_t%d", i, i)] = fmt.Sprintf(`CREATE TABLE t%d (id int PRIMARY KEY); CREATE INDEX t%d_id_idx ON t%d (id);`, i, i, i)
		}
		src := migrationSource(files)

		for round := range 3 {
			pool, connStr := blankDatabase(t)
			start := make(chan struct{})
			results := make(chan error, 2)
			var wg sync.WaitGroup
			for range 2 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					results <- store.RunMigrations(context.Background(), migrationOptions(connStr, store.MigrationModeAuto, src))
				}()
			}
			close(start)
			wg.Wait()
			close(results)
			for err := range results {
				require.NoError(t, err, "round %d", round)
			}
			version, dirty := recordedMigration(t, pool)
			assert.Equal(t, int64(migrationCount), version, "round %d", round)
			assert.False(t, dirty)
			for i := 1; i <= migrationCount; i++ {
				assert.True(t, tableExists(t, pool, fmt.Sprintf("t%d", i)), "round %d table t%d", round, i)
			}
		}
	})
}

func TestDB065RunnerWaitsForAVersionBeingApplied(t *testing.T) {
	ctx := context.Background()
	pool, connStr := blankDatabase(t)
	opts := migrationOptions(connStr, store.MigrationModeAuto, migrationSource(map[string]string{
		"000001_create_t1": `CREATE TABLE t1 (id int PRIMARY KEY);`,
	}))
	require.NoError(t, store.RunMigrations(ctx, opts))

	other, err := pool.Acquire(ctx)
	require.NoError(t, err)
	t.Cleanup(other.Release)
	var dbName string
	require.NoError(t, other.QueryRow(ctx, `SELECT current_database()`).Scan(&dbName))
	lockID, err := database.GenerateAdvisoryLockId(dbName, "public", store.MigrationsTable)
	require.NoError(t, err)
	waiting := func(lockType string) bool {
		var blocked bool
		err := pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_database d ON d.oid = l.database
			               WHERE d.datname = current_database() AND l.locktype = $1 AND NOT l.granted)`, lockType).Scan(&blocked)
		return err == nil && blocked
	}

	// Stop the runner inside its first read of the version, then act as another
	// instance that starts applying: it holds the runners' lock and its version
	// is marked dirty.
	tx, err := other.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `LOCK TABLE strait_migrations IN ACCESS EXCLUSIVE MODE`)
	require.NoError(t, err)
	done := make(chan error, 1)
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Add(1)
	go func() {
		defer wg.Done()
		done <- store.RunMigrations(ctx, opts)
	}()
	require.Eventually(t, func() bool { return waiting("relation") }, 10*time.Second, 10*time.Millisecond)
	_, err = tx.Exec(ctx, `SELECT pg_advisory_lock($1)`, lockID)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `UPDATE strait_migrations SET dirty = true`)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(ctx))

	require.Eventually(t, func() bool { return len(done) > 0 || waiting("advisory") }, 10*time.Second, 10*time.Millisecond)
	_, err = other.Exec(ctx, `UPDATE strait_migrations SET dirty = false`)
	require.NoError(t, err)
	_, err = other.Exec(ctx, `SELECT pg_advisory_unlock($1)`, lockID)
	require.NoError(t, err)

	require.NoError(t, <-done)
}

func TestDB069ConcurrentIndexMigration(t *testing.T) {
	ctx := context.Background()

	t.Run("DB-069 an index built concurrently in its own file leaves writes unblocked while it waits and ends valid", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		base := map[string]string{
			"000001_hot_table": `CREATE TABLE hot (id bigserial PRIMARY KEY, v int NOT NULL); INSERT INTO hot (v) SELECT g FROM generate_series(1, 1000) g;`,
		}
		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, migrationSource(base))))

		// An open writer transaction makes the concurrent build wait, which holds
		// the migration in progress while other writers prove they are not blocked.
		holder, err := pool.Begin(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { _ = holder.Rollback(ctx) })
		_, err = holder.Exec(ctx, `INSERT INTO hot (v) VALUES (-1)`)
		require.NoError(t, err)

		withIndex := map[string]string{
			"000001_hot_table": base["000001_hot_table"],
			"000002_hot_v_idx": `CREATE INDEX CONCURRENTLY hot_v_idx ON hot (v);`,
			"000003_after_idx": `SELECT 1;`,
		}
		done := make(chan error, 1)
		go func() {
			done <- store.RunMigrations(context.Background(), migrationOptions(connStr, store.MigrationModeAuto, migrationSource(withIndex)))
		}()

		buildInProgress := func() bool {
			var building bool
			err := pool.QueryRow(ctx, `
				SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND state = 'active' AND query ILIKE '%CREATE INDEX CONCURRENTLY hot_v_idx%'
				AND pid <> pg_backend_pid())`).Scan(&building)
			return err == nil && building
		}
		require.Eventually(t, buildInProgress, 10*time.Second, 25*time.Millisecond, "the index build never started")
		require.True(t, buildInProgress(), "the build is still waiting on the open writer")

		for i := range 20 {
			insertCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, err := pool.Exec(insertCtx, `INSERT INTO hot (v) VALUES ($1)`, 5000+i)
			cancel()
			require.NoError(t, err, "a write during the concurrent build must not block")
		}

		require.NoError(t, holder.Commit(ctx))
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(60 * time.Second):
			t.Fatal("the migration did not finish after the writer ended")
		}

		var valid bool
		require.NoError(t, pool.QueryRow(ctx, `SELECT indisvalid FROM pg_index WHERE indexrelid = 'hot_v_idx'::regclass`).Scan(&valid))
		assert.True(t, valid)
		version, dirty := recordedMigration(t, pool)
		assert.Equal(t, int64(3), version)
		assert.False(t, dirty)
	})

	t.Run("DB-069 a concurrent index in a file with other statements fails whole and is rolled back", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		src := migrationSource(map[string]string{
			"000001_hot_table": `CREATE TABLE hot (id bigserial PRIMARY KEY, v int NOT NULL);`,
			"000002_mixed":     `CREATE TABLE mixed_marker (id int); CREATE INDEX CONCURRENTLY hot_v_idx ON hot (v);`,
		})

		err := store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, src))

		require.Error(t, err)
		assert.Contains(t, strings.ToLower(err.Error()), "transaction block", "Postgres refuses a concurrent build inside a multi-statement file")
		assert.False(t, tableExists(t, pool, "mixed_marker"), "the other statement in the file did not survive")
	})
}

func TestDB071And072SchemaVersusBinary(t *testing.T) {
	ctx := context.Background()
	two := migrationSource(map[string]string{
		"000001_a": `CREATE TABLE a (id int);`,
		"000002_b": `CREATE TABLE b (id int);`,
	})
	three := migrationSource(map[string]string{
		"000001_a":     `CREATE TABLE a (id int);`,
		"000002_b":     `CREATE TABLE b (id int);`,
		"000003_add_c": `CREATE TABLE c (id int);`,
	})

	t.Run("DB-071 validate mode refuses a database that is behind and names the missing migration", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, two)))

		err := store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeValidate, three))

		require.ErrorIs(t, err, store.ErrMigrationsPending)
		assert.Contains(t, err.Error(), "000003_add_c")
		assert.False(t, tableExists(t, pool, "c"), "validate mode applies nothing")

		stateErr := store.New(pool).CheckMigrationState(ctx, three)
		require.ErrorIs(t, stateErr, store.ErrMigrationsPending, "the startup check refuses in every mode, including manual")
		assert.Contains(t, stateErr.Error(), "000003_add_c")
	})

	t.Run("DB-071 validate mode on a database that is current serves", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, three)))

		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeValidate, three)))
		require.NoError(t, store.New(pool).CheckMigrationState(ctx, three))
	})

	t.Run("DB-071 auto mode migrates a database that is behind before serving", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, two)))

		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, three)))

		assert.True(t, tableExists(t, pool, "c"))
		require.NoError(t, store.New(pool).CheckMigrationState(ctx, three))
	})

	t.Run("DB-071 a dirty database refuses in every applying mode", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, two)))
		_, err := pool.Exec(ctx, `UPDATE `+store.MigrationsTable+` SET dirty = true`)
		require.NoError(t, err)

		for _, mode := range []string{store.MigrationModeAuto, store.MigrationModeValidate} {
			err := store.RunMigrations(ctx, migrationOptions(connStr, mode, two))
			require.ErrorIs(t, err, store.ErrMigrationDirty, mode)
		}
		require.ErrorIs(t, store.New(pool).CheckMigrationState(ctx, two), store.ErrMigrationDirty)
	})

	t.Run("DB-072 a schema ahead of the binary by one additive migration keeps serving in every mode", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, three)))

		// The old binary only knows the first two migrations.
		for _, mode := range []string{store.MigrationModeAuto, store.MigrationModeValidate, store.MigrationModeManual} {
			require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, mode, two)), mode)
		}
		require.NoError(t, store.New(pool).CheckMigrationState(ctx, two))
		version, dirty := recordedMigration(t, pool)
		assert.Equal(t, int64(3), version, "the old binary did not move the schema back")
		assert.False(t, dirty)
		assert.True(t, tableExists(t, pool, "c"))
	})

	t.Run("DB-072 a binary ahead of the schema refuses to serve", func(t *testing.T) {
		pool, connStr := blankDatabase(t)
		require.NoError(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeAuto, two)))

		require.ErrorIs(t, store.New(pool).CheckMigrationState(ctx, three), store.ErrMigrationsPending)
		require.ErrorIs(t, store.RunMigrations(ctx, migrationOptions(connStr, store.MigrationModeValidate, three)), store.ErrMigrationsPending)
	})

	t.Run("DB-071 a database managed outside this runner passes the startup check", func(t *testing.T) {
		pool, _ := blankDatabase(t)

		require.NoError(t, store.New(pool).CheckMigrationState(ctx, three), "no migrations table: the schema is managed elsewhere")
	})
}

func TestDB073ServerOlderThan18IsRefused(t *testing.T) {
	t.Run("DB-073 a PostgreSQL 17 server fails naming uuidv7() before any table is created", func(t *testing.T) {
		ctx := context.Background()
		container, err := tcpostgres.Run(ctx, "postgres:17-alpine",
			tcpostgres.WithDatabase("testdb"),
			tcpostgres.WithUsername("test"),
			tcpostgres.WithPassword("test"),
			testcontainers.WithWaitStrategy(
				wait.ForLog("database system is ready to accept connections").
					WithOccurrence(2).
					WithStartupTimeout(180*time.Second),
			),
		)
		testcontainers.CleanupContainer(t, container)
		require.NoError(t, err)
		connStr, err := container.ConnectionString(ctx, "sslmode=disable")
		require.NoError(t, err)
		require.NoError(t, testutil.WaitForPostgres(ctx, connStr))
		pool, err := pgxpool.New(ctx, connStr)
		require.NoError(t, err)
		t.Cleanup(pool.Close)

		for _, mode := range []string{store.MigrationModeAuto, store.MigrationModeValidate} {
			err := store.RunMigrations(ctx, migrationOptions(connStr, mode, nil))

			require.ErrorIs(t, err, store.ErrMigrationServerTooOld, mode)
			assert.Contains(t, err.Error(), "uuidv7()", mode)
		}

		var created int
		require.NoError(t, pool.QueryRow(ctx, `
			SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname IN ('public', 'pgque')`).Scan(&created))
		assert.Zero(t, created, "not even the migration version table was created")
	})
}

func TestDB088V1DatabaseIsRefused(t *testing.T) {
	ctx := context.Background()
	// A v1 database records a version far above the v2 history, which would
	// otherwise read as a schema that is merely ahead of the binary.
	v1Database := func(t *testing.T) (*pgxpool.Pool, string) {
		t.Helper()
		pool, connStr := blankDatabase(t)
		_, err := pool.Exec(ctx, `
			CREATE TABLE strait_schema_migrations (version bigint NOT NULL PRIMARY KEY, dirty boolean NOT NULL);
			INSERT INTO strait_schema_migrations VALUES (349, false);`)
		require.NoError(t, err)
		return pool, connStr
	}

	for _, mode := range []string{store.MigrationModeAuto, store.MigrationModeValidate} {
		t.Run("DB-088 "+mode+" mode refuses a v1 database and applies nothing", func(t *testing.T) {
			pool, connStr := v1Database(t)

			err := store.RunMigrations(ctx, migrationOptions(connStr, mode, nil))

			require.ErrorIs(t, err, store.ErrMigrationV1Database)
			assert.False(t, tableExists(t, pool, store.MigrationsTable))
			assert.False(t, tableExists(t, pool, "jobs"))
		})
	}

	t.Run("DB-088 the startup check refuses a v1 database in manual mode too", func(t *testing.T) {
		pool, _ := v1Database(t)

		require.ErrorIs(t, store.New(pool).CheckMigrationState(ctx, nil), store.ErrMigrationV1Database)
	})
}

func TestChangesPgqueObjects(t *testing.T) {
	for name, tc := range map[string]struct {
		body string
		want bool
	}{
		"create table":       {"CREATE TABLE pgque.extra (id int);", true},
		"alter table":        {"ALTER TABLE pgque.queue ADD COLUMN x int;", true},
		"drop function":      {"DROP FUNCTION IF EXISTS pgque.ticker(text);", true},
		"grant":              {"GRANT EXECUTE ON FUNCTION pgque.ticker(text) TO app;", true},
		"calls from a body":  {"CREATE FUNCTION queue_force_tick(p text) RETURNS void LANGUAGE plpgsql AS $$ BEGIN PERFORM pgque.ticker(p); END; $$;", false},
		"no pgque reference": {"CREATE TABLE jobs (id int);", false},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, changesPgqueObjects(tc.body))
		})
	}
}
