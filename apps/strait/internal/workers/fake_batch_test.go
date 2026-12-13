package workers

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"strait/internal/store"
)

// fakeBatch lets a fake database take the batch a bound write sends: the
// statements that name the project succeed and every other statement reaches
// the fake as if it had been sent on its own.
func fakeBatch(ctx context.Context, db store.DBTX, batch *pgx.Batch) pgx.BatchResults {
	return &fakeBatchResults{ctx: ctx, db: db, queued: batch.QueuedQueries}
}

type fakeBatchResults struct {
	pgx.BatchResults

	ctx    context.Context //nolint:containedctx // a batch's results are read under the context it was sent with
	db     store.DBTX
	queued []*pgx.QueuedQuery
}

func (r *fakeBatchResults) Exec() (pgconn.CommandTag, error) {
	query := r.next()
	if strings.HasPrefix(query.SQL, "SELECT set_config(") {
		return pgconn.CommandTag{}, nil
	}
	return r.db.Exec(r.ctx, query.SQL, query.Arguments...)
}

func (r *fakeBatchResults) QueryRow() pgx.Row {
	query := r.next()
	return r.db.QueryRow(r.ctx, query.SQL, query.Arguments...)
}

func (r *fakeBatchResults) Close() error { return nil }

func (r *fakeBatchResults) next() *pgx.QueuedQuery {
	query := r.queued[0]
	r.queued = r.queued[1:]
	return query
}

func (d *openTaskDB) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, d, batch)
}
