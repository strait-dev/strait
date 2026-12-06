package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5/pgconn"
)

// v1MigrationsTable is where Strait v1 recorded its version. Its presence marks a
// database this binary cannot upgrade.
const v1MigrationsTable = "strait_schema_migrations"

// minMigrationServerVersion is PostgreSQL 18, the first release with uuidv7().
const minMigrationServerVersion = 180000

// migrationPoolerPorts are the ports connection poolers listen on by convention:
// 6432 is the PgBouncer default and 6543 the Supabase transaction pooler.
var migrationPoolerPorts = []uint16{6432, 6543}

var (
	// ErrMigrationPooler means the database URL points at a connection pooler.
	// Migrations hold a session advisory lock and session settings, which a
	// transaction pooler does not keep.
	ErrMigrationPooler = errors.New("migrations need a direct database connection, not a connection pooler")
	// ErrMigrationServerTooOld means the server is older than PostgreSQL 18.
	ErrMigrationServerTooOld = errors.New("PostgreSQL 18 or newer is required for uuidv7()")
	// ErrMigrationV1Database means the database was created by Strait v1, which
	// has no in-place upgrade.
	ErrMigrationV1Database = errors.New("database was created by Strait v1; point this binary at a new, empty database")
)

// CheckMigrationDatabaseURL rejects a database URL on a connection pooler port.
// It reads only the URL, so nothing reaches the server.
func CheckMigrationDatabaseURL(databaseURL string) error {
	cfg, err := pgconn.ParseConfig(databaseURL)
	if err != nil {
		return fmt.Errorf("parse database url: %w", err)
	}
	ports := []uint16{cfg.Port}
	for _, fallback := range cfg.Fallbacks {
		ports = append(ports, fallback.Port)
	}
	for _, port := range ports {
		if slices.Contains(migrationPoolerPorts, port) {
			return fmt.Errorf("%w: port %d is a pooler port; use the server's direct port, or set MIGRATION_MODE=manual and run `strait migrate up` against the direct port", ErrMigrationPooler, port)
		}
	}
	return nil
}

// MigrationTargetQuerier is the part of *sql.DB and *sql.Conn that
// CheckMigrationTarget needs.
type MigrationTargetQuerier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// CheckMigrationTarget rejects a server or database that migrations cannot run
// on. It must run before the migration driver, which creates its version table
// on first use.
func CheckMigrationTarget(ctx context.Context, db MigrationTargetQuerier) error {
	var (
		serverVersion int
		hasV1Table    bool
	)
	err := db.QueryRowContext(ctx,
		`SELECT current_setting('server_version_num')::int, to_regclass($1) IS NOT NULL`,
		v1MigrationsTable).Scan(&serverVersion, &hasV1Table)
	if err != nil {
		return fmt.Errorf("check migration target: %w", err)
	}
	if serverVersion < minMigrationServerVersion {
		return fmt.Errorf("%w: server_version_num is %d", ErrMigrationServerTooOld, serverVersion)
	}
	if hasV1Table {
		return fmt.Errorf("%w (found table %s)", ErrMigrationV1Database, v1MigrationsTable)
	}
	return nil
}
