package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// JobLimitError is returned by CreateJobWithinLimit when the project already
// holds as many jobs as its max_jobs setting allows.
type JobLimitError struct {
	Limit int64
	Used  int64
}

func (e *JobLimitError) Error() string {
	return fmt.Sprintf("project holds %d jobs of at most %d", e.Used, e.Limit)
}

// LockJobCreate takes the lock of CreateJobWithinLimit ahead of it, until the
// transaction ctx carries ends. A transaction that creates several jobs takes it
// before the first, so that it never waits for the lock while it holds a slug
// another transaction wants.
func (q *Queries) LockJobCreate(ctx context.Context, scope ProjectScope) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockJobCreate")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("lock job create: %w", err)
	}
	return lockJobCreates(ctx, q.db, projectID)
}

func lockJobCreates(ctx context.Context, db DBTX, projectID string) error {
	if _, err := db.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended('job_limit:' || $1::uuid::text, 0))`, projectID); err != nil {
		return fmt.Errorf("lock job create: %w", err)
	}
	return nil
}

// CreateJobWithinLimit is CreateJob for a project with a max_jobs setting. Creates
// of one project wait for each other, until the transaction of each ends, so two
// at one below the limit cannot both pass. A project that holds more jobs than its
// limit, because the limit came later, keeps them.
func (q *Queries) CreateJobWithinLimit(ctx context.Context, job *domain.Job) error {
	q = q.forRecord(ctx, job.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateJobWithinLimit")
	defer span.End()

	create := func(q *Queries) error {
		if err := lockJobCreates(ctx, q.db, job.ProjectID); err != nil {
			return err
		}
		var limit, used int64
		if err := q.db.QueryRow(ctx, `
			SELECT COALESCE((SELECT max_jobs FROM project_settings WHERE project_id = $1), 0),
			       (SELECT COUNT(*) FROM jobs WHERE project_id = $1)`, job.ProjectID).Scan(&limit, &used); err != nil {
			return fmt.Errorf("count jobs before create: %w", err)
		}
		if limit > 0 && used >= limit {
			return &JobLimitError{Limit: limit, Used: used}
		}
		return q.CreateJob(ctx, job)
	}
	if _, held := TxFromContext(ctx); held {
		return create(q)
	}
	if _, held := q.db.(pgx.Tx); held {
		return create(q)
	}
	return q.withTx(ctx, create)
}
