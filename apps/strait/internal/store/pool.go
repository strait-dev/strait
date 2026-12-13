package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"strait/internal/config"
)

// unpreparedExecMode is how a server behind a pooler that tracks no prepared
// statements sends its queries: in the extended protocol with the unnamed
// statement, parsed again in each round trip, so nothing has to survive on the
// server connection. The client asks the server for the parameter types once per
// connection and statement. The simple protocol also needs no statement, but it
// guesses each type from the Go value and sends JSON bytes as bytea, which a jsonb
// column refuses.
const unpreparedExecMode = pgx.QueryExecModeCacheDescribe

// NewPoolConfig builds the pgx pool configuration for every pool the server
// opens. Statement, lock and idle-in-transaction timeouts ride in the startup
// message of every connection, so a pool cannot be created without them: config
// validation rejects zero for each, and this is the only place a pool config is
// made (the pool_policy test fails on any other).
//
// Callers attach their own tracer and open the pool.
func NewPoolConfig(cfg *config.Config) (*pgxpool.Config, error) {
	poolConfig, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse postgres config: %w", err)
	}
	if cfg.DBPgBouncerMode && !cfg.DBPgBouncerPrepared {
		poolConfig.ConnConfig.DefaultQueryExecMode = unpreparedExecMode
	}
	poolConfig.MaxConns = cfg.DBMaxConns
	poolConfig.MinConns = cfg.DBMinConns
	poolConfig.MaxConnLifetime = cfg.DBMaxConnLifetime
	poolConfig.MaxConnIdleTime = cfg.DBMaxConnIdleTime
	if cfg.DBHealthCheckPeriod > 0 {
		poolConfig.HealthCheckPeriod = cfg.DBHealthCheckPeriod
	}

	// These MVCC horizon guardrails and timeouts are applied to every connection
	// in the pool through the startup message. They stop stray long transactions
	// from pinning the xmin horizon and blocking autovacuum on hot queue tables.
	//
	// A transaction-mode pooler rejects or drops startup parameters and shares each
	// server connection between clients, so behind one the timeouts come from
	// the database role (ALTER ROLE ... SET) and nothing is set per session.
	// CheckPoolTimeouts reports a role that lacks them.
	if poolConfig.ConnConfig.RuntimeParams == nil {
		poolConfig.ConnConfig.RuntimeParams = make(map[string]string)
	}
	if cfg.DBPgBouncerMode {
		for _, name := range poolTimeoutSettings {
			delete(poolConfig.ConnConfig.RuntimeParams, name)
		}
		return poolConfig, nil
	}
	config.ApplyDBRuntimeParams(poolConfig.ConnConfig.RuntimeParams, cfg)

	if cfg.DBTransactionTimeout > 0 {
		setTransactionTimeout(poolConfig, cfg.DBTransactionTimeout)
	}
	return poolConfig, nil
}

// setTransactionTimeout adds the setting to every new connection of the pool.
// transaction_timeout is Postgres 17+; it is set after connecting and the error
// ignored, so that the pool still boots on older servers.
func setTransactionTimeout(poolConfig *pgxpool.Config, timeout time.Duration) {
	prevAfterConnect := poolConfig.AfterConnect
	timeoutMs := timeout.Milliseconds()
	poolConfig.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if prevAfterConnect != nil {
			if err := prevAfterConnect(ctx, conn); err != nil {
				return err
			}
		}
		if _, err := conn.Exec(ctx, fmt.Sprintf("SET transaction_timeout = %d", timeoutMs)); err != nil {
			slog.Debug("transaction_timeout unsupported on this postgres version", "error", err)
		}
		return nil
	}
}

// poolTimeoutSettings are the Postgres settings every pool must carry.
var poolTimeoutSettings = [...]string{"statement_timeout", "lock_timeout", "idle_in_transaction_session_timeout"}

// ErrPoolTimeoutsNotApplied means a connection from the pool does not carry the
// timeouts the configuration asks for, as when a pooler dropped the startup
// parameters and the database role sets none.
var ErrPoolTimeoutsNotApplied = errors.New("pool timeouts are not applied")

// DBQueryer is the part of a pool that CheckPoolTimeouts needs.
type DBQueryer = Querier

// CheckPoolTimeouts compares the timeouts a pooled connection reports with the
// configured ones. A mismatch is ErrPoolTimeoutsNotApplied naming each setting.
func CheckPoolTimeouts(ctx context.Context, db DBQueryer, cfg *config.Config) error {
	rows, err := db.Query(ctx, `SELECT name, setting::bigint FROM pg_settings WHERE name = ANY($1)`, poolTimeoutSettings[:])
	if err != nil {
		return fmt.Errorf("read pool timeouts: %w", err)
	}
	defer rows.Close()
	got := make(map[string]int64, len(poolTimeoutSettings))
	for rows.Next() {
		var name string
		var ms int64
		if err := rows.Scan(&name, &ms); err != nil {
			return fmt.Errorf("read pool timeouts: %w", err)
		}
		got[name] = ms
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read pool timeouts: %w", err)
	}

	want := map[string]time.Duration{
		"statement_timeout":                   cfg.DBStatementTimeout,
		"lock_timeout":                        cfg.DBLockTimeout,
		"idle_in_transaction_session_timeout": cfg.DBIdleInTransactionTimeout,
	}
	var mismatches []string
	for _, name := range poolTimeoutSettings {
		if got[name] != want[name].Milliseconds() {
			mismatches = append(mismatches, fmt.Sprintf("%s is %dms, want %dms", name, got[name], want[name].Milliseconds()))
		}
	}
	if len(mismatches) > 0 {
		return fmt.Errorf("%w: %s", ErrPoolTimeoutsNotApplied, strings.Join(mismatches, "; "))
	}
	return nil
}
