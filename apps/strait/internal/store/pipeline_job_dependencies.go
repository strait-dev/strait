package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// jobDependencyChannel carries the id of a job that another job now depends on.
const jobDependencyChannel = "strait_job_dependencies"

const (
	jobDependencyDialTimeout = 5 * time.Second
	// jobDependencyPingEvery is how long a quiet listener goes before a round
	// trip checks that its session is still there.
	jobDependencyPingEvery = 5 * time.Second
)

// JobDependencyListener is a server session that hears of new job dependencies.
// A notification ends with the session, so it must reach PostgreSQL directly and
// never through a transaction-mode pooler.
type JobDependencyListener struct {
	conn *pgx.Conn
}

// ListenForJobDependencies dials databaseURL and subscribes.
func ListenForJobDependencies(ctx context.Context, databaseURL string) (*JobDependencyListener, error) {
	cfg, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse job dependency listener url: %w", err)
	}
	cfg.ConnectTimeout = jobDependencyDialTimeout
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = map[string]string{}
	}
	cfg.RuntimeParams["application_name"] = "strait-job-dependencies"
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect job dependency listener: %w", err)
	}
	listener := &JobDependencyListener{conn: conn}
	if _, err := conn.Exec(ctx, "LISTEN "+jobDependencyChannel); err != nil {
		return nil, errors.Join(fmt.Errorf("listen for job dependencies: %w", err), listener.Close(ctx))
	}
	return listener, nil
}

// Next returns the id of the next job that gained a dependent. An error means
// the session is no longer usable.
func (l *JobDependencyListener) Next(ctx context.Context) (string, error) {
	for {
		waitCtx, cancel := context.WithTimeout(ctx, jobDependencyPingEvery)
		notification, err := l.conn.WaitForNotification(waitCtx)
		quiet := waitCtx.Err() != nil
		cancel()
		switch {
		case err == nil:
			return notification.Payload, nil
		case ctx.Err() != nil:
			return "", ctx.Err()
		case !quiet || l.conn.IsClosed():
			return "", fmt.Errorf("wait for job dependency: %w", err)
		}
		if err := l.ping(ctx); err != nil {
			return "", err
		}
	}
}

// Close ends the session.
func (l *JobDependencyListener) Close(ctx context.Context) error {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), jobDependencyDialTimeout)
	defer cancel()
	if err := l.conn.Close(closeCtx); err != nil {
		return fmt.Errorf("close job dependency listener: %w", err)
	}
	return nil
}

func (l *JobDependencyListener) ping(ctx context.Context) error {
	pingCtx, cancel := context.WithTimeout(ctx, jobDependencyDialTimeout)
	defer cancel()
	if err := l.conn.Ping(pingCtx); err != nil {
		return fmt.Errorf("ping job dependency listener: %w", err)
	}
	return nil
}
