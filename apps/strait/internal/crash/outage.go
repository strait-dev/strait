//go:build crash

package crash

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// OutageStats is what a database outage did.
type OutageStats struct {
	// Terminated counts the server backends of the stack database that the
	// outage closed, the harness's own checker connections included.
	Terminated int
	// Down is how long the stack database refused new connections.
	Down time.Duration
}

// DatabaseOutage makes the stack database act like a primary that failed
// over: it refuses new connections, closes every open connection (in-flight
// transactions roll back), stays down for down, then accepts connections
// again. The shared Postgres server and other databases stay up. The
// database is always reopened, even when ctx ends first.
func (s *Stack) DatabaseOutage(ctx context.Context, down time.Duration) (OutageStats, error) {
	admin := s.env.DB.Pool
	name := pgx.Identifier{s.dbName}.Sanitize()
	if _, err := admin.Exec(ctx, "ALTER DATABASE "+name+" WITH ALLOW_CONNECTIONS false"); err != nil {
		return OutageStats{}, fmt.Errorf("refuse connections to the stack database: %w", err)
	}
	start := time.Now()
	reopen := func() error {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if _, err := admin.Exec(rctx, "ALTER DATABASE "+name+" WITH ALLOW_CONNECTIONS true"); err != nil {
			return fmt.Errorf("accept connections to the stack database again: %w", err)
		}
		return nil
	}

	var stats OutageStats
	err := admin.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE pg_terminate_backend(pid))
		FROM pg_stat_activity
		WHERE datname = $1 AND pid <> pg_backend_pid()`, s.dbName).Scan(&stats.Terminated)
	if err != nil {
		if rerr := reopen(); rerr != nil {
			return stats, fmt.Errorf("close stack database connections: %w (and %w)", err, rerr)
		}
		return stats, fmt.Errorf("close stack database connections: %w", err)
	}
	select {
	case <-ctx.Done():
	case <-time.After(down - time.Since(start)):
	}
	if err := reopen(); err != nil {
		return stats, err
	}
	stats.Down = time.Since(start)
	return stats, ctx.Err()
}
