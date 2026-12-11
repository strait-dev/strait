package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
	"strait/internal/store"
)

type PostgresRunWriter struct {
	db               store.DBTX
	statementTimeout time.Duration
	metrics          *QueueMetrics
	backpressure     *Backpressure
}

type PostgresRunWriterOption func(*PostgresRunWriter)

func WithStatementTimeout(d time.Duration) PostgresRunWriterOption {
	return func(q *PostgresRunWriter) {
		q.statementTimeout = d
	}
}

// WithBackpressureController attaches a backpressure controller so
// EnqueueBatch consults the token bucket before inserting rows.
func WithBackpressureController(bp *Backpressure) PostgresRunWriterOption {
	return func(q *PostgresRunWriter) {
		q.backpressure = bp
	}
}

// NewPostgresRunWriter creates the Postgres run writer used by PgQue.
func NewPostgresRunWriter(db store.DBTX, opts ...PostgresRunWriterOption) *PostgresRunWriter {
	m, _ := Metrics()
	q := &PostgresRunWriter{db: db, metrics: m}
	for _, opt := range opts {
		if opt != nil {
			opt(q)
		}
	}
	return q
}

func (q *PostgresRunWriter) Enqueue(ctx context.Context, run *domain.JobRun) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.Enqueue")
	defer span.End()

	insert, err := prepareRunEnqueue(run)
	if err != nil {
		return err
	}

	needsManagedTx := run.IdempotencyKey != "" || q.backpressure != nil
	if needsManagedTx {
		if beginner, ok := q.db.(store.TxBeginner); ok {
			return q.enqueueInManagedTx(ctx, beginner, run, insert)
		}
		if err := claimTriggerKey(ctx, q.db, run, "enqueue run"); err != nil {
			return err
		}
		if err := q.consumeBackpressure(ctx, q.db, run, "enqueue run"); err != nil {
			return err
		}
	}

	return q.insertPreparedRun(ctx, q.db, run, insert, "enqueue run")
}

// EnqueueInTx inserts a run using the caller's transaction. A run with an
// idempotency key claims the key in the same transaction, and gets
// domain.ErrIdempotencyConflict when the key answers with another run.
func (q *PostgresRunWriter) EnqueueInTx(ctx context.Context, tx store.DBTX, run *domain.JobRun) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.EnqueueInTx")
	defer span.End()

	insert, err := prepareRunEnqueue(run)
	if err != nil {
		return err
	}
	return q.insertInTx(ctx, tx, run, insert)
}

// prepareRunEnqueue returns the statement that creates run. The state follows
// the schedule alone: a run due now is queued, a later one scheduled.
func prepareRunEnqueue(run *domain.JobRun) (store.RunInsert, error) {
	run.Status = ""
	insert, err := store.PrepareRunInsert(run)
	if err != nil {
		return store.RunInsert{}, fmt.Errorf("enqueue run: %w", err)
	}
	return insert, nil
}

// claimTriggerKey gives the run's idempotency key to the run on db, before the
// insert. A run without a key claims nothing.
func claimTriggerKey(ctx context.Context, db store.DBTX, run *domain.JobRun, op string) error {
	if run.IdempotencyKey == "" {
		return nil
	}
	heldBy, err := store.ClaimTriggerKey(ctx, db, store.TriggerKey{
		ProjectID:    run.ProjectID,
		Kind:         store.TriggerKeyJob,
		DefinitionID: run.JobID,
		Key:          run.IdempotencyKey,
	}, run.ID)
	if err != nil {
		return enqueueInsertError(op, err)
	}
	if heldBy != "" {
		return domain.ErrIdempotencyConflict
	}
	return nil
}

// enqueueInsertError marks the insert failures that retrying cannot fix.
func enqueueInsertError(op string, err error) error {
	if errors.Is(err, domain.ErrIdempotencyConflict) {
		return domain.ErrIdempotencyConflict
	}
	if errors.Is(err, store.ErrJobNotFound) {
		return &TerminalEnqueueError{Reason: "job_not_found", Err: fmt.Errorf("%s: %w", op, err)}
	}
	if terminal := classifyTerminalEnqueueInsertError(err); terminal != nil {
		return &TerminalEnqueueError{Reason: terminal.reason, Err: fmt.Errorf("%s: %w", op, err)}
	}
	return fmt.Errorf("%s: %w", op, err)
}

type terminalEnqueueReason struct {
	reason string
}

func classifyTerminalEnqueueInsertError(err error) *terminalEnqueueReason {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return nil
	}

	switch pgErr.Code {
	case "23503":
		return &terminalEnqueueReason{reason: "foreign_key_violation"}
	case "23502":
		return &terminalEnqueueReason{reason: "not_null_violation"}
	case "23514":
		return &terminalEnqueueReason{reason: "check_violation"}
	case "22P02":
		return &terminalEnqueueReason{reason: "invalid_text_representation"}
	}

	if len(pgErr.Code) >= 2 {
		switch pgErr.Code[:2] {
		case "22":
			return &terminalEnqueueReason{reason: "data_exception"}
		case "23":
			return &terminalEnqueueReason{reason: "integrity_constraint_violation"}
		}
	}

	return nil
}

// EnqueueBatch inserts the runs in one round trip, each with its outbox row.
// The caller supplies a transaction when the runs must be created together with
// their ready events. PgQue emits ready events after this writer persists rows.
func (q *PostgresRunWriter) EnqueueBatch(ctx context.Context, runs []*domain.JobRun) (int64, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "queue.EnqueueBatch")
	defer span.End()

	if len(runs) == 0 {
		return 0, nil
	}

	if q.backpressure != nil {
		projectID := runs[0].ProjectID
		if err := q.backpressure.TryConsumeN(ctx, projectID, len(runs)); err != nil {
			return 0, err
		}
	}

	inserts := make([]store.RunInsert, len(runs))
	keyed := false
	for i, run := range runs {
		insert, err := prepareRunEnqueue(run)
		if err != nil {
			return 0, fmt.Errorf("enqueue batch: %w", err)
		}
		inserts[i] = insert
		keyed = keyed || run.IdempotencyKey != ""
	}

	// Keys must commit with their runs. Without them the batch is one implicit
	// transaction already.
	beginner, canBegin := q.db.(store.TxBeginner)
	if !keyed || !canBegin {
		return insertRunBatch(ctx, q.db, runs, inserts)
	}
	tx, err := beginner.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("enqueue batch: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	inserted, err := insertRunBatch(ctx, tx, runs, inserts)
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("enqueue batch: commit: %w", err)
	}
	return inserted, nil
}

// insertInTx claims the run's key and its backpressure token and inserts it, on tx.
func (q *PostgresRunWriter) insertInTx(ctx context.Context, tx store.DBTX, run *domain.JobRun, insert store.RunInsert) error {
	if err := claimTriggerKey(ctx, tx, run, "enqueue run in tx"); err != nil {
		return err
	}
	if err := q.consumeBackpressure(ctx, tx, run, "enqueue run in tx"); err != nil {
		return err
	}
	return q.insertPreparedRun(ctx, tx, run, insert, "enqueue run in tx")
}

// enqueueInManagedTx runs the enqueue inside a transaction when either the
// trigger key or backpressure accounting must commit atomically with the row
// insert.
func (q *PostgresRunWriter) enqueueInManagedTx(
	ctx context.Context,
	beginner store.TxBeginner,
	run *domain.JobRun,
	insert store.RunInsert,
) error {
	// The lease the backpressure refill takes is credited only once this
	// transaction commits, and settles when the function ends either way.
	ctx, settler := withLeaseSettler(ctx)
	defer settler.settle(false)

	tx, err := beginner.Begin(ctx)
	if err != nil {
		return fmt.Errorf("enqueue run: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := claimTriggerKey(ctx, tx, run, "enqueue run"); err != nil {
		return err
	}
	if err := q.consumeBackpressure(ctx, tx, run, "enqueue run"); err != nil {
		return err
	}

	if err := q.insertPreparedRun(ctx, tx, run, insert, "enqueue run"); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("enqueue run: commit: %w", err)
	}
	settler.settle(true)
	return nil
}

func (q *PostgresRunWriter) consumeBackpressure(ctx context.Context, db store.DBTX, run *domain.JobRun, op string) error {
	if q.backpressure == nil {
		return nil
	}
	err := q.backpressure.consumeForRun(ctx, db, run.ProjectID)
	if err != nil {
		if errors.Is(err, ErrEnqueueThrottled) {
			return err
		}
		return fmt.Errorf("%s: backpressure: %w", op, err)
	}
	return nil
}

func (q *PostgresRunWriter) insertPreparedRun(
	ctx context.Context,
	db store.DBTX,
	run *domain.JobRun,
	insert store.RunInsert,
	op string,
) error {
	if err := store.InsertRun(ctx, db, run, insert); err != nil {
		return enqueueInsertError(op, err)
	}
	return nil
}

func insertRunBatch(ctx context.Context, db store.DBTX, runs []*domain.JobRun, inserts []store.RunInsert) (int64, error) {
	sender, ok := db.(batchSender)
	if !ok {
		return 0, errors.New("enqueue batch: underlying db does not support batches")
	}

	var batch pgx.Batch
	for i, run := range runs {
		if err := claimTriggerKey(ctx, db, run, "enqueue batch"); err != nil {
			return 0, err
		}
		batch.Queue(inserts[i].SQL, inserts[i].Args...)
	}

	results := sender.SendBatch(ctx, &batch)
	err := readInsertedRuns(results, runs)
	if closeErr := results.Close(); err == nil && closeErr != nil {
		err = enqueueInsertError("enqueue batch", closeErr)
	}
	if err != nil {
		return 0, err
	}
	return int64(len(runs)), nil
}

func readInsertedRuns(results pgx.BatchResults, runs []*domain.JobRun) error {
	for _, run := range runs {
		err := store.ScanInsertedRun(results.QueryRow(), run)
		if err == nil {
			continue
		}
		if errors.Is(err, pgx.ErrNoRows) {
			err = store.ErrJobNotFound
			if run.IdempotencyKey != "" {
				err = domain.ErrIdempotencyConflict
			}
		}
		return enqueueInsertError("enqueue batch", err)
	}
	return nil
}

func runQueueName(queueName string) string {
	if queueName == "" {
		return "default"
	}
	return queueName
}

// recordClaimMetrics samples the observed queue lag and retry schedule lag
// for the claimed run. Called from every successful dequeue variant.
func (q *PostgresRunWriter) recordClaimMetrics(ctx context.Context, run *domain.JobRun) {
	if q.metrics == nil || run == nil {
		return
	}
	if !run.CreatedAt.IsZero() {
		age := time.Since(run.CreatedAt).Seconds()
		if age >= 0 {
			q.metrics.OldestQueuedAge.Record(ctx, age)
		}
	}
}
