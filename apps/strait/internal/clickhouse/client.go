// Package clickhouse exports finished work to ClickHouse and answers the analytics reads from it. Runs never depend on
// it: without ClickHouse only analytics have no answer, and say so.
package clickhouse

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"sync/atomic"
	"time"

	_ "github.com/ClickHouse/clickhouse-go/v2" // registers "clickhouse" database/sql driver
)

const (
	connMaxLifetime = 30 * time.Minute
	// dialTimeout bounds a connection attempt. The driver does not end one when its context ends, so without this a read
	// waits out the driver's own 30 seconds on a server that is gone.
	dialTimeout = "5s"
)

// Client wraps a ClickHouse connection pool with health checks and graceful shutdown.
// When disabled (nil), all operations are no-ops.
type Client struct {
	db     *sql.DB
	logger *slog.Logger
	// deduplicateInsert caches hasDeduplicateInsert.
	deduplicateInsert atomic.Pointer[bool]
	// schemaPending is set until EnsureSchema has made the tables. schemaLock holds one value while it does.
	schemaPending atomic.Bool
	schemaLock    chan struct{}
}

// Config holds ClickHouse connection settings.
type Config struct {
	URL          string // ClickHouse native protocol URL (e.g., clickhouse://localhost:9000)
	Database     string // Target database name
	Enabled      bool   // Feature gate
	MaxOpenConns int    // Max open connections (default 10)
	MaxIdleConns int    // Max idle connections (default 5)
}

// New creates a new ClickHouse client. Returns nil if disabled. It does not connect, so the server may be down: a caller
// that writes calls EnsureSchema first, as the Exporter does.
func New(cfg Config, logger *slog.Logger) (*Client, error) {
	if !cfg.Enabled {
		return nil, nil //nolint:nilnil // nil client is a valid disabled state.
	}
	if cfg.URL == "" {
		return nil, errors.New("clickhouse: URL is required when enabled")
	}
	if logger == nil {
		logger = slog.Default()
	}

	connURL, err := buildConnURL(cfg.URL, cfg.Database)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: %w", err)
	}

	db, err := sql.Open("clickhouse", connURL)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: open connection: %w", err)
	}

	maxOpen := cfg.MaxOpenConns
	if maxOpen <= 0 {
		maxOpen = 10
	}
	maxIdle := cfg.MaxIdleConns
	if maxIdle <= 0 {
		maxIdle = 5
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(connMaxLifetime)

	client := &Client{db: db, logger: logger, schemaLock: make(chan struct{}, 1)}
	client.schemaPending.Store(true)
	return client, nil
}

// EnsureSchema makes the tables, unless this client already has. Nothing may be written before it succeeded: a table
// without its token window keeps no token, and a missing view counts nothing.
func (c *Client) EnsureSchema(ctx context.Context) error {
	if c == nil || !c.schemaPending.Load() {
		return nil
	}
	select {
	case c.schemaLock <- struct{}{}:
		defer func() { <-c.schemaLock }()
	case <-ctx.Done():
		return fmt.Errorf("wait for the clickhouse schema: %w", ctx.Err())
	}
	if !c.schemaPending.Load() {
		return nil
	}
	if err := CreateSchema(ctx, c); err != nil {
		return fmt.Errorf("create the clickhouse schema: %w", err)
	}
	c.schemaPending.Store(false)
	c.logger.Info("clickhouse schema ready")
	return nil
}

// Ping reports why the server does not answer.
func (c *Client) Ping(ctx context.Context) error {
	if c == nil || c.db == nil {
		return errors.New("clickhouse: client is nil")
	}
	return c.db.PingContext(ctx)
}

// Healthy returns true if the ClickHouse connection is alive.
func (c *Client) Healthy(ctx context.Context) bool {
	if c == nil || c.db == nil {
		return false
	}
	return c.db.PingContext(ctx) == nil
}

// Close gracefully shuts down the ClickHouse connection pool.
func (c *Client) Close() error {
	if c == nil || c.db == nil {
		return nil
	}
	return c.db.Close()
}

// DB returns the underlying *sql.DB for direct queries. May be nil.
func (c *Client) DB() *sql.DB {
	if c == nil {
		return nil
	}
	return c.db
}

// buildConnURL adds the database name and the dial timeout as query parameters, where the URL does not set them.
func buildConnURL(rawURL, database string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("parse URL: %w", err)
	}
	q := u.Query()
	for name, value := range map[string]string{"database": database, "dial_timeout": dialTimeout} {
		if value != "" && q.Get(name) == "" {
			q.Set(name, value)
		}
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

// withMilliseconds returns args with each time as the text of its Unix seconds with milliseconds, which a DateTime64(3)
// column reads in any time zone. The driver writes a time argument to the second, and drops the rest.
func withMilliseconds(args []any) []any {
	bound := make([]any, len(args))
	for i, arg := range args {
		switch at := arg.(type) {
		case time.Time:
			bound[i] = milliseconds(at)
		case *time.Time:
			if at == nil {
				bound[i] = nil
			} else {
				bound[i] = milliseconds(*at)
			}
		default:
			bound[i] = arg
		}
	}
	return bound
}

// tenDigits is the first Unix second with ten digits, in 2001. ClickHouse reads fewer digits as a date.
const tenDigits = 1_000_000_000

func milliseconds(at time.Time) any {
	if at.Unix() < tenDigits {
		return at
	}
	return fmt.Sprintf("%d.%03d", at.Unix(), at.Nanosecond()/int(time.Millisecond))
}

// Exec executes a query without returning rows.
func (c *Client) Exec(ctx context.Context, query string, args ...any) error {
	if c == nil || c.db == nil {
		return nil
	}
	_, err := c.db.ExecContext(ctx, query, withMilliseconds(args)...)
	return err
}

// Query executes a query that returns rows.
func (c *Client) Query(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if c == nil || c.db == nil {
		return nil, errors.New("clickhouse: client is nil")
	}
	return c.db.QueryContext(ctx, query, withMilliseconds(args)...)
}

// QueryRow executes a query that returns at most one row.
// Returns (nil, error) when the client is disabled/nil instead of panicking.
func (c *Client) QueryRow(ctx context.Context, query string, args ...any) (*sql.Row, error) {
	if c == nil || c.db == nil {
		return nil, errors.New("clickhouse: client is nil")
	}
	return c.db.QueryRowContext(ctx, query, withMilliseconds(args)...), nil
}
