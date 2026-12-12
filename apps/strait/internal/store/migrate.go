package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"regexp"
	"sort"
	"strconv"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/golang-migrate/migrate/v4/database"
	pgmigrate "github.com/golang-migrate/migrate/v4/database/postgres"
	"github.com/golang-migrate/migrate/v4/source/iofs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" database/sql driver the migration connection uses

	"strait/migrations"
)

// MigrationsTable is the table the runner records the applied version in.
const MigrationsTable = "strait_migrations"

// Migration modes. MigrationModeAuto applies pending migrations, MigrationModeValidate
// refuses to continue when any is pending, and MigrationModeManual leaves the schema alone.
const (
	MigrationModeAuto     = "auto"
	MigrationModeValidate = "validate"
	MigrationModeManual   = "manual"
)

var (
	// ErrMigrationsPending means the database is behind the binary: at least one
	// embedded migration has not been applied.
	ErrMigrationsPending = errors.New("database schema is behind this binary")
	// ErrMigrationDirty means a migration started and did not finish cleanly, so
	// the recorded version cannot be trusted until an operator resolves it.
	ErrMigrationDirty = errors.New("database has a dirty migration")
)

// MigrationOptions configures RunMigrations.
type MigrationOptions struct {
	DatabaseURL string
	// Mode is one of the MigrationMode constants.
	Mode string
	// LockTimeout bounds how long a statement may wait for a lock, including the
	// advisory lock that serializes concurrent runners. Zero leaves it unset.
	LockTimeout time.Duration
	// Source holds the NNNNNN_name.up.sql and NNNNNN_name.down.sql files. Nil uses
	// the migrations embedded in the binary.
	Source fs.FS
}

// MigrationFile is one up migration in a source.
type MigrationFile struct {
	Version uint
	// Name is the file stem, for example "000306_pgque_vendor".
	Name string
	// Path is the up file's path inside the source.
	Path string
}

var migrationUpFile = regexp.MustCompile(`^(\d+)_(.+)\.up\.sql$`)

// MigrationFiles lists the up migrations in src ordered by version. A nil src
// lists the embedded migrations.
func MigrationFiles(src fs.FS) ([]MigrationFile, error) {
	if src == nil {
		src = migrations.FS
	}
	entries, err := fs.ReadDir(src, ".")
	if err != nil {
		return nil, fmt.Errorf("read migration source: %w", err)
	}
	files := make([]MigrationFile, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		m := migrationUpFile.FindStringSubmatch(entry.Name())
		if m == nil {
			continue
		}
		version, err := strconv.ParseUint(m[1], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("parse migration version in %s: %w", entry.Name(), err)
		}
		files = append(files, MigrationFile{
			Version: uint(version),
			Name:    m[1] + "_" + m[2],
			Path:    entry.Name(),
		})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Version < files[j].Version })
	return files, nil
}

// RunMigrations brings the database to the source's latest migration according
// to the mode. Concurrent runners are serialized by the driver's advisory lock,
// so each migration is applied once and a runner that arrives late finds nothing
// left to do.
//
// A database that is ahead of the source, as happens while old instances are
// still running after an additive migration, is left alone and the call succeeds.
func RunMigrations(ctx context.Context, opts MigrationOptions) error {
	switch opts.Mode {
	case MigrationModeManual:
		slog.Info("migration mode is manual, skipping migrations")
		return nil
	case MigrationModeAuto, MigrationModeValidate:
	default:
		return fmt.Errorf("unknown migration mode: %s", opts.Mode)
	}

	src, files, err := migrationSet(opts)
	if err != nil {
		return err
	}

	db, err := sql.Open("pgx", opts.DatabaseURL)
	if err != nil {
		return fmt.Errorf("open sql connection: %w", err)
	}
	defer db.Close()

	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("open migration connection: %w", err)
	}
	defer conn.Close()

	if err := CheckMigrationTarget(ctx, conn); err != nil {
		return err
	}

	if opts.LockTimeout > 0 {
		if err := setMigrationLockTimeout(ctx, conn, opts.LockTimeout); err != nil {
			return err
		}
	}

	m, driver, err := newMigrator(ctx, conn, src)
	if err != nil {
		return err
	}

	version, err := cleanMigrationVersion(m, driver)
	if err != nil {
		return err
	}

	return applyMigrations(m, opts.Mode, src, files, version)
}

// migrationSet returns the migrations to run, after checking that the URL can run
// them.
func migrationSet(opts MigrationOptions) (fs.FS, []MigrationFile, error) {
	src := opts.Source
	if src == nil {
		src = migrations.FS
	}
	files, err := MigrationFiles(src)
	if err != nil {
		return nil, nil, err
	}
	if err := CheckMigrationDatabaseURL(opts.DatabaseURL); err != nil {
		return nil, nil, err
	}
	return src, files, nil
}

// newMigrator builds the migrator of src over conn.
func newMigrator(ctx context.Context, conn *sql.Conn, src fs.FS) (*migrate.Migrate, database.Driver, error) {
	driver, err := pgmigrate.WithConnection(ctx, conn, &pgmigrate.Config{MigrationsTable: MigrationsTable})
	if err != nil {
		return nil, nil, fmt.Errorf("create migration driver: %w", err)
	}
	source, err := iofs.New(src, ".")
	if err != nil {
		return nil, nil, fmt.Errorf("create migration source: %w", err)
	}
	m, err := migrate.NewWithInstance("iofs", source, "postgres", driver)
	if err != nil {
		return nil, nil, fmt.Errorf("create migrator: %w", err)
	}
	return m, driver, nil
}

// applyMigrations applies what is pending over a clean database at version, or
// only reports it in validate mode.
func applyMigrations(m *migrate.Migrate, mode string, src fs.FS, files []MigrationFile, version uint) error {
	if len(files) > 0 && version > files[len(files)-1].Version {
		slog.Info("database schema is ahead of this binary, leaving it as is",
			"database_version", version, "binary_version", files[len(files)-1].Version)
		return nil
	}

	if mode == MigrationModeValidate {
		slog.Info("migration mode is validate, skipping apply")
		return migrationPendingError(files, version)
	}

	if err := m.Up(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		return failedMigrationError(m, src, files, err)
	}
	slog.Info("migrations applied")
	return nil
}

// setMigrationLockTimeout sets lock_timeout on the connection golang-migrate's
// PostgreSQL driver uses. A pool-level SET can land on a different connection and
// leave migration DDL waiting indefinitely on locks.
func setMigrationLockTimeout(ctx context.Context, conn *sql.Conn, timeout time.Duration) error {
	lockTimeoutMs := timeout.Milliseconds()
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("SET lock_timeout = '%dms'", lockTimeoutMs)); err != nil {
		return fmt.Errorf("set lock_timeout: %w", err)
	}
	slog.Info("migration lock timeout set", "timeout_ms", lockTimeoutMs)
	return nil
}

// cleanMigrationVersion returns the recorded version, or an error when it is
// marked dirty. A database with no version is at 0.
func cleanMigrationVersion(m *migrate.Migrate, driver database.Driver) (uint, error) {
	version, dirty, err := m.Version()
	if dirty {
		// A runner marks a version dirty while it applies it. Reading again under
		// the lock tells another instance's work in progress from a failure.
		version, dirty, err = versionUnderLock(m, driver)
	}
	if err != nil && !errors.Is(err, migrate.ErrNilVersion) {
		return 0, fmt.Errorf("check migration version: %w", err)
	}
	slog.Info("current migration state", "version", version, "dirty", dirty)
	if dirty {
		return 0, fmt.Errorf("%w at version %d; resolve manually", ErrMigrationDirty, version)
	}
	return version, nil
}

// versionUnderLock reads the recorded version while no other runner is applying
// one.
func versionUnderLock(m *migrate.Migrate, driver database.Driver) (version uint, dirty bool, err error) {
	if err := driver.Lock(); err != nil {
		return 0, false, fmt.Errorf("lock migrations: %w", err)
	}
	version, dirty, err = m.Version()
	if unlockErr := driver.Unlock(); unlockErr != nil {
		return 0, false, errors.Join(err, fmt.Errorf("unlock migrations: %w", unlockErr))
	}
	return version, dirty, err
}

// failedMigrationError names the migration that failed. When the file ran as one
// transaction, the database rolled all of it back, so the recorded version goes
// back to the last good one and a corrected file applies on the next run. A file
// that can partly apply keeps its dirty marker for an operator to resolve.
func failedMigrationError(m *migrate.Migrate, src fs.FS, files []MigrationFile, cause error) error {
	version, dirty, vErr := m.Version()
	if vErr != nil || !dirty {
		return fmt.Errorf("apply migrations: %w", cause)
	}
	failed := migrationName(files, version)
	idx := sort.Search(len(files), func(i int) bool { return files[i].Version >= version })
	previous := -1
	if idx > 0 {
		previous = int(files[idx-1].Version)
	}

	if idx < len(files) && files[idx].Version == version && migrationRunsAsOneTransaction(src, files[idx].Path) {
		if forceErr := m.Force(previous); forceErr != nil {
			return fmt.Errorf("migration %s failed and could not be reset: %w; reset error: %w", failed, cause, forceErr)
		}
		slog.Warn("migration failed and was rolled back as a whole", "migration", failed, "version", previous)
		return fmt.Errorf("migration %s failed and was rolled back: %w", failed, cause)
	}
	return fmt.Errorf("migration %s failed and the database is marked dirty at version %d: %w", failed, version, cause)
}

// nonTransactionalSQL matches statements that cannot run inside, or end, a
// transaction, so a file holding one can fail after part of it took effect.
var nonTransactionalSQL = regexp.MustCompile(`(?i)\b(concurrently|vacuum|commit|rollback|alter\s+system|create\s+database|drop\s+database|create\s+tablespace|drop\s+tablespace)\b`)

func migrationRunsAsOneTransaction(src fs.FS, path string) bool {
	body, err := fs.ReadFile(src, path)
	if err != nil {
		return false
	}
	return !nonTransactionalSQL.Match(body)
}

func migrationName(files []MigrationFile, version uint) string {
	for _, f := range files {
		if f.Version == version {
			return f.Name
		}
	}
	return fmt.Sprintf("%06d", version)
}

// migrationPendingError reports the first migration after version, or nil when
// version has reached the latest file.
func migrationPendingError(files []MigrationFile, version uint) error {
	if len(files) == 0 {
		return nil
	}
	latest := files[len(files)-1]
	if version >= latest.Version {
		return nil
	}
	missing := files[0]
	for _, f := range files {
		if f.Version > version {
			missing = f
			break
		}
	}
	return fmt.Errorf("%w: database is at migration %06d and this binary needs %06d; first missing migration is %s; apply it or set MIGRATION_MODE=auto",
		ErrMigrationsPending, version, latest.Version, missing.Name)
}

// CheckMigrationState compares the version recorded in the migrations table with
// the source's latest file. A database behind the source fails with
// ErrMigrationsPending naming the first missing migration. A database ahead of
// the source passes, so instances from the previous release keep serving after
// an additive migration. A database that holds the Strait v1 version table fails
// with ErrMigrationV1Database. When neither table exists, the schema is managed
// outside this runner and the check passes. A nil src uses the embedded
// migrations.
func (q *Queries) CheckMigrationState(ctx context.Context, src fs.FS) error {
	files, err := MigrationFiles(src)
	if err != nil {
		return err
	}
	var (
		version int64
		dirty   bool
	)
	err = q.db.QueryRow(ctx, `SELECT version, dirty FROM `+MigrationsTable+` LIMIT 1`).Scan(&version, &dirty)
	if err != nil {
		var pgErr *pgconn.PgError
		switch {
		case errors.As(err, &pgErr) && pgErr.Code == "42P01":
			if v1Err := q.checkNotV1Database(ctx); v1Err != nil {
				return v1Err
			}
			slog.Warn("migration table not found; skipping the schema version check", "table", MigrationsTable)
			return nil
		case errors.Is(err, pgx.ErrNoRows):
			version = 0
		default:
			return fmt.Errorf("read migration state: %w", err)
		}
	}
	if dirty {
		return fmt.Errorf("%w at version %d; resolve manually", ErrMigrationDirty, version)
	}
	return migrationPendingError(files, uint(max(version, 0)))
}

func (q *Queries) checkNotV1Database(ctx context.Context) error {
	var hasV1Table bool
	if err := q.db.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, v1MigrationsTable).Scan(&hasV1Table); err != nil {
		return fmt.Errorf("check for a v1 database: %w", err)
	}
	if hasV1Table {
		return fmt.Errorf("%w (found table %s)", ErrMigrationV1Database, v1MigrationsTable)
	}
	return nil
}
