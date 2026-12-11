package store

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// fakeBatch lets a fake database take the batch a bound write sends: the bind
// statements succeed and every other statement reaches the fake as if it had
// been sent on its own.
func fakeBatch(ctx context.Context, db DBTX, batch *pgx.Batch) pgx.BatchResults {
	return &fakeBatchResults{ctx: ctx, db: db, queued: batch.QueuedQueries}
}

type fakeBatchResults struct {
	pgx.BatchResults

	ctx    context.Context //nolint:containedctx // a batch's results are read under the context it was sent with
	db     DBTX
	queued []*pgx.QueuedQuery
}

func (r *fakeBatchResults) Exec() (pgconn.CommandTag, error) {
	query := r.next()
	switch query.SQL {
	case saveProjectSQL, bindProjectSQL, bindFreeProjectSQL, restoreProjectSQL:
		return pgconn.CommandTag{}, nil
	}
	return r.db.Exec(r.ctx, query.SQL, query.Arguments...)
}

func (r *fakeBatchResults) Query() (pgx.Rows, error) {
	query := r.next()
	rows, err := r.db.Query(r.ctx, query.SQL, query.Arguments...)
	if rows == nil {
		// pgx hands back rows to close even when the statement failed.
		return noRows{err: err}, err
	}
	return rows, err
}

// noRows stands for the rows of a statement that sent none.
type noRows struct {
	pgx.Rows

	err error
}

func (noRows) Close()                                       {}
func (r noRows) Err() error                                 { return r.err }
func (noRows) Next() bool                                   { return false }
func (noRows) CommandTag() pgconn.CommandTag                { return pgconn.CommandTag{} }
func (noRows) FieldDescriptions() []pgconn.FieldDescription { return nil }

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

func (m *mockDBTX) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, m, batch)
}

func (t *idempotencyDeleteErrTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, t, batch)
}

func (t *fuzzCaptureTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, t, batch)
}

func (tx *eventTriggerTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, tx, batch)
}

func (f *fakeDBTXForSigningKeyCache) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, f, batch)
}

func (f *fakeDBTXForBootstrap) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, f, batch)
}

func (t *outboxRetryTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, t, batch)
}

func (t *auditDeadletterTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, t, batch)
}

func (t *apiKeyTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, t, batch)
}

func (t *auditKeyRotationFakeDB) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, t, batch)
}

func (t *fuzzCaptureDB) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, t, batch)
}

func (t *fuzzCaptureTxBeginner) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, t, batch)
}

func (t *idempotencyDeleteErrBeginner) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, t, batch)
}

func (t *fakeTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return fakeBatch(ctx, t, batch)
}
