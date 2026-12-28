//go:build integration || crash

package testutil

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/golang-migrate/migrate/v4"
	// Required for golang-migrate postgres driver registration.
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	// Required for golang-migrate file source driver registration.
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

type TestDB struct {
	Pool      *pgxpool.Pool
	Container *postgres.PostgresContainer
	ConnStr   string
	cleanup   func(context.Context) error
}

// PostgresImage is the container image test databases run on: the one
// PostgreSQL release Strait supports.
const PostgresImage = "postgres:19.0"

// testPostgresSettings are the server settings of test databases, in the order
// they are passed. Tests run on the settings production runs on (see
// internal/pgtuning), except that fsync is off: a test needs no durability and
// a disk flush would only slow it down. Packages that run at the same time share one
// server, and some start every process of a deployment, so it takes more connections.
var testPostgresSettings = [][2]string{
	{"fsync", "off"},
	{"max_connections", "300"},
	{"wal_level", "replica"},
	{"wal_compression", "lz4"},
	{"checkpoint_timeout", "15min"},
	{"max_wal_size", "4GB"},
	{"random_page_cost", "1.1"},
	{"effective_io_concurrency", "200"},
}

// PostgresCommand is the command line of a test database container.
// STRAIT_TEST_POSTGRES_ARGS, a space separated list of name=value pairs, adds
// settings or replaces one of the defaults, which is how the benchmarks compare
// server settings on one harness.
func PostgresCommand() []string {
	settings := slices.Clone(testPostgresSettings)
	for pair := range strings.FieldsSeq(os.Getenv("STRAIT_TEST_POSTGRES_ARGS")) {
		name, value, ok := strings.Cut(pair, "=")
		if !ok {
			continue
		}
		if i := slices.IndexFunc(settings, func(s [2]string) bool { return s[0] == name }); i >= 0 {
			settings[i][1] = value
			continue
		}
		settings = append(settings, [2]string{name, value})
	}
	command := make([]string, 1, 1+2*len(settings))
	command[0] = "postgres"
	for _, setting := range settings {
		command = append(command, "-c", setting[0]+"="+setting[1])
	}
	return command
}

// SetupTestDB returns an isolated migrated database. By default it reuses a
// process-local/testcontainers Postgres container and clones a migrated
// template database, so callers keep isolation without paying container and
// migration startup on every test. Set STRAIT_TEST_FRESH_CONTAINER=1 to force
// the historical one-container-per-call behavior.
func SetupTestDB(ctx context.Context, migrationsPath string) (*TestDB, error) {
	if os.Getenv("STRAIT_TEST_FRESH_CONTAINER") == "1" {
		return SetupFreshTestDB(ctx, migrationsPath)
	}
	return SetupSharedTestDB(ctx, migrationsPath, "default")
}

// SetupSharedTestDB returns a database of its own on the shared server, cloned
// from the template of migrationsPath.
func SetupSharedTestDB(ctx context.Context, migrationsPath, namespace string) (*TestDB, error) {
	logTiming := testTiming("SetupSharedTestDB " + namespace)
	defer logTiming()

	shared, err := getSharedPostgres(ctx)
	if err != nil {
		return nil, err
	}

	hash, err := migrationHash(migrationsPath)
	if err != nil {
		return nil, fmt.Errorf("hash migrations: %w", err)
	}
	templateDB := "template_strait_" + hash[:16]

	// A single connection, not a pool: the template lock belongs to the session
	// that took it, and no connection stays open between setup and cleanup, so
	// any number of test databases cost the server nothing here.
	admin, err := pgx.Connect(ctx, shared.ConnStr)
	if err != nil {
		return nil, fmt.Errorf("connect to shared postgres: %w", err)
	}
	defer func() { _ = admin.Close(context.WithoutCancel(ctx)) }()

	if err := ensureTemplateDB(ctx, admin, shared.ConnStr, templateDB, migrationsPath); err != nil {
		return nil, err
	}

	dbName := isolatedDBName(namespace)
	if _, err := admin.Exec(ctx, fmt.Sprintf("CREATE DATABASE %s TEMPLATE %s", quoteIdent(dbName), quoteIdent(templateDB))); err != nil {
		return nil, fmt.Errorf("create isolated test database %s: %w", dbName, err)
	}
	drop := func(ctx context.Context) error {
		conn, err := pgx.Connect(ctx, shared.ConnStr)
		if err != nil {
			return fmt.Errorf("connect to drop test database %s: %w", dbName, err)
		}
		defer func() { _ = conn.Close(ctx) }()
		return dropDatabase(ctx, conn, dbName)
	}

	connStr, err := connStringForDB(shared.ConnStr, dbName)
	if err != nil {
		_ = drop(ctx)
		return nil, err
	}
	pool, err := newTestDBPool(ctx, connStr)
	if err != nil {
		_ = drop(ctx)
		return nil, fmt.Errorf("create isolated test pool: %w", err)
	}

	return &TestDB{
		Pool:    pool,
		ConnStr: connStr,
		cleanup: func(ctx context.Context) error {
			recordIndexUsage(ctx, connStr)
			return drop(ctx)
		},
	}, nil
}

func SetupFreshTestDB(ctx context.Context, migrationsPath string) (*TestDB, error) {
	logTiming := testTiming("SetupFreshTestDB")
	defer logTiming()

	pgContainer, err := postgres.Run(ctx, PostgresImage,
		postgres.WithDatabase("testdb"),
		postgres.WithUsername("test"),
		postgres.WithPassword("test"),
		testcontainers.WithCmd(PostgresCommand()...),
		testcontainers.WithWaitStrategy(
			wait.ForMappedPort("5432/tcp").
				WithStartupTimeout(180*time.Second),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("start postgres container: %w", err)
	}

	connStr, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		_ = pgContainer.Terminate(ctx)
		return nil, fmt.Errorf("get connection string: %w", err)
	}

	m, err := runMigrationsWhenReady(connStr, migrationsPath)
	if err != nil {
		_ = pgContainer.Terminate(ctx)
		return nil, err
	}
	defer func() {
		_, _ = m.Close()
	}()

	pool, err := newTestDBPool(ctx, connStr)
	if err != nil {
		_ = pgContainer.Terminate(ctx)
		return nil, fmt.Errorf("create pool: %w", err)
	}

	// Create a non-superuser role for RLS tests. The POSTGRES_USER the
	// testcontainers image creates (`test`) is a superuser, which bypasses
	// row-level security even under FORCE ROW LEVEL SECURITY. Without a
	// non-superuser role, we can't actually test that RLS policies filter
	// cross-tenant rows. Tests that need to verify RLS enforcement do
	// `SET LOCAL ROLE strait_app` inside their transaction to temporarily
	// drop to this role. The superuser that seeded the data is implicitly
	// a member of all roles so SET LOCAL ROLE just works.
	if err := setupRLSTestRole(ctx, pool); err != nil {
		pool.Close()
		_ = pgContainer.Terminate(ctx)
		return nil, fmt.Errorf("setup rls test role: %w", err)
	}

	return &TestDB{
		Pool:      pool,
		Container: pgContainer,
		ConnStr:   connStr,
	}, nil
}

type sharedPostgres struct {
	Container *postgres.PostgresContainer
	ConnStr   string
}

var (
	sharedPostgresMu              sync.Mutex
	sharedPostgresVal             *sharedPostgres
	persistentTestcontainersOnce  sync.Once
	errPersistentContainersConfig error
)

func getSharedPostgres(ctx context.Context) (*sharedPostgres, error) {
	sharedPostgresMu.Lock()
	defer sharedPostgresMu.Unlock()
	if sharedPostgresVal != nil {
		return sharedPostgresVal, nil
	}
	if err := configurePersistentTestcontainers(); err != nil {
		return nil, err
	}

	container, err := postgres.Run(ctx, PostgresImage,
		postgres.WithDatabase("testdb"),
		postgres.WithUsername("test"),
		postgres.WithPassword("test"),
		testcontainers.WithCmd(PostgresCommand()...),
		testcontainers.WithWaitStrategy(
			wait.ForMappedPort("5432/tcp").
				WithStartupTimeout(180*time.Second),
		),
		sharedContainerReuse("postgres"),
	)
	if err != nil {
		return nil, fmt.Errorf("start shared postgres container: %w", err)
	}

	connStr, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return nil, fmt.Errorf("get shared postgres connection string: %w", err)
	}
	if err := waitForPostgresReady(ctx, connStr); err != nil {
		return nil, fmt.Errorf("wait for shared postgres readiness: %w", err)
	}

	sharedPostgresVal = &sharedPostgres{Container: container, ConnStr: connStr}
	return sharedPostgresVal, nil
}

// sharedContainerReuse is the option that makes a shared container the one a later process finds by
// name. Ryuk removes a container about ten seconds after the process that created it exits, so a
// process that found it then would lose its database in the middle of its run. A process reuses
// the container only when persistence has turned Ryuk off; otherwise it starts its own, which Ryuk
// removes when that process is done.
func sharedContainerReuse(kind string) testcontainers.ContainerCustomizer {
	if os.Getenv("STRAIT_TEST_PERSIST_CONTAINERS") != "1" {
		return testcontainers.CustomizeRequestOption(func(*testcontainers.GenericContainerRequest) error { return nil })
	}
	return testcontainers.WithReuseByName(sharedContainerName(kind))
}

func configurePersistentTestcontainers() error {
	persistentTestcontainersOnce.Do(func() {
		if os.Getenv("STRAIT_TEST_PERSIST_CONTAINERS") != "1" {
			return
		}
		if v := os.Getenv("TESTCONTAINERS_RYUK_DISABLED"); v != "" && v != "true" {
			errPersistentContainersConfig = fmt.Errorf("STRAIT_TEST_PERSIST_CONTAINERS=1 requires TESTCONTAINERS_RYUK_DISABLED to be unset or true, got %q", v)
			return
		}
		_ = os.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true")
	})
	return errPersistentContainersConfig
}

// WaitForPostgres returns once connStr answers a ping. A container's port is mapped before the
// server behind it takes connections, and a pooler listens before it can reach its upstream, so a
// test that connects as soon as the port is open is reset by the peer now and then. A test that
// starts a container of its own waits here, on the address it will use, before its first query.
func WaitForPostgres(ctx context.Context, connStr string) error {
	return waitForPostgresReady(ctx, connStr)
}

func waitForPostgresReady(ctx context.Context, connStr string) error {
	deadline := time.Now().Add(180 * time.Second)
	var lastErr error
	for {
		pool, err := newTestDBPool(ctx, connStr)
		if err == nil {
			err = pool.Ping(ctx)
			pool.Close()
			if err == nil {
				return nil
			}
		}
		lastErr = err
		if time.Now().After(deadline) {
			return fmt.Errorf("ping postgres: %w", lastErr)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// ensureTemplateDB builds, once per server, the migrated database that test
// databases are cloned from. A finished template is sealed: marked as a
// template and closed to connections, so no process can hold it open while
// another clones it. A template that is not sealed was left by a process that
// died while building it, and is built again.
func ensureTemplateDB(ctx context.Context, admin *pgx.Conn, adminConnStr, templateDB, migrationsPath string) error {
	logTiming := testTiming("ensureTemplateDB " + templateDB)
	defer logTiming()

	if _, err := admin.Exec(ctx, `SELECT pg_advisory_lock(hashtext($1))`, templateDB); err != nil {
		return fmt.Errorf("lock template database %s: %w", templateDB, err)
	}
	defer func() {
		_, _ = admin.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock(hashtext($1))`, templateDB)
	}()

	var sealed bool
	err := admin.QueryRow(ctx, `SELECT datistemplate AND NOT datallowconn FROM pg_database WHERE datname = $1`, templateDB).Scan(&sealed)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return fmt.Errorf("check template database %s: %w", templateDB, err)
	case sealed:
		return nil
	default:
		if err := dropDatabase(ctx, admin, templateDB); err != nil {
			return err
		}
	}

	if _, err := admin.Exec(ctx, "CREATE DATABASE "+quoteIdent(templateDB)); err != nil {
		return fmt.Errorf("create template database %s: %w", templateDB, err)
	}
	if err := buildTemplateDB(ctx, adminConnStr, templateDB, migrationsPath); err != nil {
		_ = dropDatabase(ctx, admin, templateDB)
		return err
	}
	if _, err := admin.Exec(ctx, "ALTER DATABASE "+quoteIdent(templateDB)+" WITH ALLOW_CONNECTIONS false IS_TEMPLATE true"); err != nil {
		return fmt.Errorf("seal template database %s: %w", templateDB, err)
	}
	return nil
}

// buildTemplateDB migrates the empty template and adds the application role,
// and closes every connection it opened.
func buildTemplateDB(ctx context.Context, adminConnStr, templateDB, migrationsPath string) error {
	templateConnStr, err := connStringForDB(adminConnStr, templateDB)
	if err != nil {
		return err
	}
	m, err := runMigrationsWhenReady(templateConnStr, migrationsPath)
	if err != nil {
		return err
	}
	_, _ = m.Close()

	pool, err := newTestDBPool(ctx, templateConnStr)
	if err != nil {
		return fmt.Errorf("create template pool: %w", err)
	}
	defer pool.Close()
	if err := setupRLSTestRole(ctx, pool); err != nil {
		return fmt.Errorf("setup template rls role: %w", err)
	}
	return nil
}

func newTestDBPool(ctx context.Context, connStr string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(connStr)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = testDBMaxConns()
	return pgxpool.NewWithConfig(ctx, cfg)
}

// TracedPool returns a second pool on the same database whose connections report
// to tracer, so a test can set up through Pool and measure through this one.
// The caller closes it.
func (tdb *TestDB) TracedPool(ctx context.Context, tracer pgx.QueryTracer) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(tdb.ConnStr)
	if err != nil {
		return nil, fmt.Errorf("parse traced pool config: %w", err)
	}
	cfg.MaxConns = testDBMaxConns()
	cfg.ConnConfig.Tracer = tracer
	return pgxpool.NewWithConfig(ctx, cfg)
}

func testDBMaxConns() int32 {
	const defaultMaxConns = int32(4)
	raw := os.Getenv("STRAIT_TEST_DB_MAX_CONNS")
	if raw == "" {
		return defaultMaxConns
	}
	n, err := strconv.ParseInt(raw, 10, 32)
	if err != nil || n < 1 {
		return defaultMaxConns
	}
	return int32(n)
}

func dropDatabase(ctx context.Context, conn *pgx.Conn, dbName string) error {
	if _, err := conn.Exec(ctx, fmt.Sprintf("DROP DATABASE IF EXISTS %s WITH (FORCE)", quoteIdent(dbName))); err != nil {
		return fmt.Errorf("drop test database %s: %w", dbName, err)
	}
	return nil
}

func migrationHash(migrationsPath string) (string, error) {
	h := sha256.New()
	err := filepath.WalkDir(migrationsPath, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		// Only the folder itself is applied; subfolders hold frozen history.
		if d.IsDir() && path != migrationsPath {
			return fs.SkipDir
		}
		if d.IsDir() || !strings.HasSuffix(path, ".sql") {
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(migrationsPath, path)
		if err != nil {
			return err
		}
		_, _ = h.Write([]byte(rel))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write(b)
		return nil
	})
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func connStringForDB(connStr, dbName string) (string, error) {
	u, err := url.Parse(connStr)
	if err != nil {
		return "", fmt.Errorf("parse postgres connection string: %w", err)
	}
	u.Path = "/" + dbName
	return u.String(), nil
}

func isolatedDBName(namespace string) string {
	name := sanitizeIdentifierPart(namespace)
	if name == "" {
		name = "test"
	}
	if len(name) > 30 {
		name = name[:30]
	}
	return "strait_" + name + "_" + randomHex(6)
}

// sharedContainerName names the container the packages of one test run share. The name holds
// the testcontainers session, which is the same for every package of one `go test` invocation and
// differs between invocations, so that a run never reuses the container of another. A container
// belongs to the session that created it: when that session ends its reaper removes the container,
// and a run that had picked it up by name loses its database in the middle of a test ("unexpected
// postmaster exit", "connection reset by peer"). Two runs on one Docker host overlap whenever one
// starts within the reaper's delay of another ending. STRAIT_TEST_PERSIST_CONTAINERS=1 turns the
// reaper off and keeps one container for every run.
func sharedContainerName(kind string) string {
	session := ""
	if os.Getenv("STRAIT_TEST_PERSIST_CONTAINERS") != "1" {
		session = testcontainers.SessionID()
	}
	return containerNameFor(kind, session)
}

func containerNameFor(kind, session string) string {
	scope := os.Getenv("STRAIT_TEST_CONTAINER_SCOPE")
	if scope == "" {
		scope = moduleRootForScope()
	}
	sum := sha256.Sum256([]byte(scope + "\x00" + kind + "\x00" + sharedContainerConfigVersion(kind) + "\x00" + session))
	return "strait-test-" + kind + "-" + hex.EncodeToString(sum[:])[:12]
}

func sharedContainerConfigVersion(kind string) string {
	switch kind {
	case "postgres":
		// The image is part of the name, so a reused container never serves
		// another release.
		return PostgresImage + "-" + strings.Join(PostgresCommand(), " ") + "-template-v3"
	case "redis":
		return RedisImage + "-db4096-v2"
	default:
		return "default-v2"
	}
}

func moduleRootForScope() string {
	wd, err := os.Getwd()
	if err != nil {
		return "unknown"
	}
	for dir := wd; ; dir = filepath.Dir(dir) {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return wd
		}
	}
}

func sanitizeIdentifierPart(s string) string {
	s = strings.ToLower(s)
	var b strings.Builder
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z':
			b.WriteRune(r)
		case r >= '0' && r <= '9':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return strings.Trim(b.String(), "_")
}

func quoteIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	return hex.EncodeToString(b)
}

func testTiming(name string) func() {
	if os.Getenv("STRAIT_TEST_TIMING") != "1" {
		return func() {}
	}
	start := time.Now()
	return func() {
		fmt.Fprintf(os.Stderr, "testutil timing: %s took %s\n", name, time.Since(start).Round(time.Millisecond))
	}
}

func runMigrationsWhenReady(connStr, migrationsPath string) (*migrate.Migrate, error) {
	deadline := time.Now().Add(180 * time.Second)
	var lastErr error
	for {
		m, err := newMigrate(connStr, migrationsPath)
		if err == nil {
			err = m.Up()
			if err == nil || errors.Is(err, migrate.ErrNoChange) {
				return m, nil
			}
			_, _ = m.Close()
		}
		lastErr = err
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("run migrations after postgres became ready: %w", lastErr)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// newMigrate connects by itself first: migrate.New leaves a goroutine behind for each try that fails.
func newMigrate(connStr, migrationsPath string) (*migrate.Migrate, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, connStr)
	if err != nil {
		return nil, err
	}
	if err := conn.Close(ctx); err != nil {
		return nil, err
	}
	return migrate.New("file://"+migrationsPath, connStr)
}

// setupRLSTestRole creates a non-superuser, non-BYPASSRLS role and grants
// it the DML privileges integration tests need. This runs after migrations
// so every table exists at grant time.
func setupRLSTestRole(ctx context.Context, pool *pgxpool.Pool) error {
	stmts := []string{
		`DO $$ BEGIN
			IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'strait_app') THEN
				CREATE ROLE strait_app NOLOGIN NOBYPASSRLS;
			END IF;
		END $$`,
		`GRANT USAGE ON SCHEMA public TO strait_app`,
		`GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public TO strait_app`,
		`GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public TO strait_app`,
		`ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO strait_app`,
		`ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO strait_app`,
		// EditPipelineVersion changes a version past the trigger that keeps it.
		`GRANT SET ON PARAMETER session_replication_role TO strait_app`,
		// The grant on all tables above would undo the append-only Record.
		`SELECT record_restrict_role('strait_app')`,
		`SELECT queue_grant_app_role('strait_app')`,
	}
	for _, s := range stmts {
		if _, err := pool.Exec(ctx, s); err != nil {
			return fmt.Errorf("exec %q: %w", s, err)
		}
	}
	return nil
}

// CleanTables empties every table the tests write.
//
// It runs between tests, so whatever is still writing to the database belongs to the test before:
// an asynchronous audit event, a worker that has not stopped, a stream that closes late. A
// TRUNCATE takes its tables one after the other, and a writer that holds a late table and then
// needs an early one deadlocks with it, with the truncate as the likelier victim. So it first waits
// for the other sessions of the database to finish what they are doing. A truncate that still
// loses a deadlock to a write that began after that is run again, which loses nothing: it asserts
// nothing and the second one starts from the same tables.
func (tdb *TestDB) CleanTables(ctx context.Context) error {
	if tdb == nil || tdb.Pool == nil {
		return nil
	}

	const attempts = 5
	var err error
	for range attempts {
		if waitErr := tdb.waitForQuietSessions(ctx); waitErr != nil {
			return waitErr
		}
		if err = tdb.truncateWritten(ctx); !isDeadlock(err) {
			break
		}
	}
	if err != nil {
		return err
	}

	return tdb.cleanPgQueTables(ctx)
}

// isDeadlock reports whether err is PostgreSQL's deadlock_detected.
func isDeadlock(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "40P01"
}

// quietSessionsTimeout bounds the wait for other sessions to finish. A session that is still busy
// after it is a loop that never stops, and the truncate runs anyway so that its error can name it.
const quietSessionsTimeout = 10 * time.Second

func (tdb *TestDB) Cleanup(ctx context.Context) {
	if tdb == nil {
		return
	}

	if tdb.Pool != nil {
		tdb.Pool.Close()
	}

	if tdb.cleanup != nil {
		_ = tdb.cleanup(ctx)
	}

	if tdb.Container != nil {
		_ = tdb.Container.Terminate(ctx)
	}
}

// cleanedTables are the tables CleanTables empties, in the order TRUNCATE takes them. The first
// three are in the order the audit writer locks them. A write still in flight from the previous
// test, such as an asynchronous audit event, then finishes before the truncate holds anything it
// needs. A table that migrations seed, such as the relay fence and the migration versions, is not
// listed: CleanTables must leave it as migrations made it.
var cleanedTables = []string{
	"record_heads",
	"audit_signing_keys",
	"record_entries",
	"resource_policies",
	"project_member_roles",
	"project_roles",
	"known_actors",
	"approval_decisions",
	"approvals",
	"approval_routes",
	"approval_settings",
	"pipeline_run_labels",
	"timers",
	"pipeline_dead_letters",
	"pipeline_step_runs",
	"pipeline_undo_waits",
	"pipeline_versions",
	"pipelines",
	"webhook_deliveries",
	"webhook_subscriptions",
	"webhook_url_approvals",
	"webhook_url_reviews",
	"project_webhook_secrets",
	"worker_signing_secrets",
	"delivery_pause",
	"notification_deliveries",
	"notification_channels",
	"run_stats",
	"api_keys",
	"cli_device_codes",
	"job_versions",
	"run_events",
	"run_waits",
	"record_checkpoints",
	"record_legal_holds",
	"audit_events_deadletter",
	"tag_policies",
	"event_subscriptions",
	"event_sources",
	"events",
	"project_event_counts",
	"trigger_keys",
	"log_drains",
	"support_grants",
	"batch_operations",
	"worker_tasks",
	"workers",
	"runs",
	"run_attempts",
	"run_slots",
	"run_parked",
	"workflow_run_steps",
	"workflow_run_pauses",
	"workflow_cleanups",
	"big_value_refs",
	"big_values",
	"secrets",
	"connections",
	"job_dependencies",
	"jobs",
	"job_groups",
	"environments",
	"endpoint_circuit_state",
	"project_settings",
	"project_tombstones",
	"organizations",
	"org_members",
	"org_former_members",
	"run_checkpoints",
	"run_outputs",
	"projects",
	"usage_daily",
	"usage_leases",
	"billing_cost_events",
	"cost_budgets",
	"outbox_claims",
	"outbox_batches",
	"enqueue_outbox",
	"enqueue_outbox_history",
	"project_rate_limits",
	"strait_pgque_routes",
	"query_plan_baselines",
	"event_outbox",
	"event_export_dead",
	"event_sink_owed",
	"event_export_batch",
	"log_drain_feed",
	"schedules",
	"anomaly_settings",
	"cache_namespace_versions",
	"deployment_versions",
	"endpoint_health_scores",
	"idempotency_keys",
	"job_cost_estimates",
	"job_memory",
	"revoked_sessions",
	"run_child_waits",
	"run_iterations",
	"run_resource_snapshots",
	"run_state",
	"run_timeline_counts",
	"strait_pgque_ready_events",
	"pipeline_policies",
}

// waitForQuietSessions returns once no other session of the database is running a statement or
// holds a transaction open.
func (tdb *TestDB) waitForQuietSessions(ctx context.Context) error {
	const busy = `
		SELECT count(*) FROM pg_stat_activity
		WHERE datname = current_database() AND pid <> pg_backend_pid()
		  AND backend_type = 'client backend'
		  AND state IN ('active', 'idle in transaction', 'idle in transaction (aborted)')`
	deadline := time.Now().Add(quietSessionsTimeout)
	for {
		var n int
		if err := tdb.Pool.QueryRow(ctx, busy).Scan(&n); err != nil {
			return fmt.Errorf("wait for quiet sessions: %w", err)
		}
		if n == 0 || time.Now().After(deadline) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for quiet sessions: %w", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// pgqueTruncateChunk is how many queue tables one truncate statement names.
const pgqueTruncateChunk = 50

// truncateWritten empties the cleaned tables that hold something. A TRUNCATE
// costs a new file per table and index whether or not the table has rows, and a
// test writes a handful of the tables. A table with no pages, in itself and in
// its partitions, was not written since migrations or the last truncate.
func (tdb *TestDB) truncateWritten(ctx context.Context) error {
	rows, err := tdb.Pool.Query(ctx, `
		SELECT t.name
		FROM unnest($1::text[]) WITH ORDINALITY AS t(name, position)
		WHERE pg_relation_size(t.name::regclass) > 0
		   OR EXISTS (SELECT 1 FROM pg_partition_tree(t.name::regclass) p WHERE pg_relation_size(p.relid) > 0)
		ORDER BY t.position`, cleanedTables)
	if err != nil {
		return fmt.Errorf("list written tables: %w", err)
	}
	written, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("list written tables: %w", err)
	}
	if len(written) == 0 {
		return nil
	}
	if _, err := tdb.Pool.Exec(ctx, "TRUNCATE TABLE "+strings.Join(written, ", ")+" CASCADE"); err != nil {
		return fmt.Errorf("clean tables: %w", err)
	}
	return nil
}

func (tdb *TestDB) cleanPgQueTables(ctx context.Context) error {
	rows, err := tdb.Pool.Query(ctx, `
		SELECT tablename
		FROM pg_tables
		WHERE schemaname = 'pgque'
		  AND (
		      tablename IN ('retry_queue', 'dead_letter')
		      OR (tablename LIKE 'event\_%' AND tablename <> 'event_template')
		  )
		ORDER BY tablename`)
	if err != nil {
		return fmt.Errorf("list pgque tables: %w", err)
	}
	defer rows.Close()

	tables := make([]string, 0)
	for rows.Next() {
		var tableName string
		if err := rows.Scan(&tableName); err != nil {
			return fmt.Errorf("scan pgque table: %w", err)
		}
		tables = append(tables, pgx.Identifier{"pgque", tableName}.Sanitize())
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("list pgque table rows: %w", err)
	}
	if len(tables) == 0 {
		return nil
	}

	// A truncate locks every table it names, so a database that has seen many queues would run
	// out of shared lock memory in one statement.
	for chunk := range slices.Chunk(tables, pgqueTruncateChunk) {
		if _, err := tdb.Pool.Exec(ctx, `TRUNCATE TABLE `+strings.Join(chunk, ", ")+` CASCADE`); err != nil {
			return fmt.Errorf("clean pgque tables: %w", err)
		}
	}
	return tdb.resetConsumers(ctx)
}

// resetConsumers puts every consumer where a consumer registered now would stand: at the newest
// tick of its queue, with no batch open. The events a consumer was reading are gone with the
// truncate above, so a consumer that kept its position and its open batch would read nothing
// until it finished a batch that no longer exists. A test that names its consumer after itself
// meets that consumer again when it is repeated.
func (tdb *TestDB) resetConsumers(ctx context.Context) error {
	if _, err := tdb.Pool.Exec(ctx, `
		UPDATE pgque.subscription s
		SET sub_last_tick = latest.tick_id, sub_next_tick = NULL, sub_batch = NULL, sub_active = now()
		FROM (SELECT tick_queue, max(tick_id) AS tick_id FROM pgque.tick GROUP BY tick_queue) latest
		WHERE latest.tick_queue = s.sub_queue AND s.sub_last_tick IS NOT NULL`); err != nil {
		return fmt.Errorf("reset pgque consumers: %w", err)
	}
	return nil
}
