package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// A write that takes a scope gets its project from forWrite and from nowhere
// else (TestScopedWritesBind). The queries it returns bind that project for row
// level security around every statement, whatever the caller's transaction or
// context named before: an organization key or the internal secret acting on a
// sibling of the request's project, or a caller that set no scope. The bind and
// the restore travel with the statement, so they cost no round trip.

// forWrite returns the queries a write of the scope runs on, with the project
// and environment to write under.
func (q *Queries) forWrite(ctx context.Context, scope TenantScope) (bound *Queries, projectID, environmentID string, err error) {
	projectID, environmentID, err = bindScope(ctx, scope)
	if err != nil {
		return q, "", "", err
	}
	return q.boundTo(projectID), projectID, environmentID, nil
}

// boundTo returns queries that name projectID around every statement, including
// those of transactions begun through them.
func (q *Queries) boundTo(projectID string) *Queries {
	db := unbound(q.db)
	binding := projectBinding{db: db, projectID: projectID}
	switch inner := db.(type) {
	case pgx.Tx:
		return q.withDB(boundTx{Tx: inner, binding: binding})
	case TxBeginner:
		return q.withDB(boundBeginner{binding})
	default:
		return q.withDB(binding)
	}
}

// unbound returns the database under a binding, so that binding again replaces
// the project instead of nesting in the first one.
func unbound(db DBTX) DBTX {
	switch bound := db.(type) {
	case boundTx:
		return bound.Tx
	case boundBeginner:
		return bound.db
	case projectBinding:
		return bound.db
	default:
		return db
	}
}

// errCannotBind refuses a database that cannot send the bind with the statement.
// Running the statement without it would leave the write under whatever scope
// the caller happened to have.
var errCannotBind = errors.New("database cannot bind a project to a statement")

const (
	saveProjectSQL    = "SELECT set_config('app.caller_project_id', COALESCE(current_setting('app.current_project_id', true), ''), true)"
	restoreProjectSQL = "SELECT set_config('app.current_project_id', current_setting('app.caller_project_id'), true)"
)

// projectBinding sends each statement between one that names the project and one
// that puts the caller's back. A batch is one transaction, or part of the open
// one, so neither setting reaches the connection's next user.
type projectBinding struct {
	db        DBTX
	projectID string
}

// send returns the results of the statement. Closing them reads the restore.
func (b projectBinding) send(ctx context.Context, sql string, args []any) (pgx.BatchResults, error) {
	return b.sendAll(ctx, []*pgx.QueuedQuery{{SQL: sql, Arguments: args}})
}

// sendAll sends queries inside the bind and returns their results. Closing them
// reads the restore.
func (b projectBinding) sendAll(ctx context.Context, queries []*pgx.QueuedQuery) (pgx.BatchResults, error) {
	sender, ok := b.db.(batchSender)
	if !ok {
		return nil, errCannotBind
	}
	batch := pgx.Batch{QueuedQueries: make([]*pgx.QueuedQuery, 0, len(queries)+3)}
	batch.Queue(saveProjectSQL)
	batch.Queue(setProjectSQL, b.projectID)
	batch.QueuedQueries = append(batch.QueuedQueries, queries...)
	batch.Queue(restoreProjectSQL)
	results := sender.SendBatch(ctx, &batch)
	for range 2 {
		if _, err := results.Exec(); err != nil {
			return nil, errors.Join(err, results.Close())
		}
	}
	return results, nil
}

// SendBatch sends the caller's batch inside the bind.
func (b projectBinding) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	results, err := b.sendAll(ctx, batch.QueuedQueries)
	if err != nil {
		return failedBatch{err: err}
	}
	return results
}

// Exec implements DBTX.
func (b projectBinding) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	results, err := b.send(ctx, sql, arguments)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	tag, err := results.Exec()
	if closeErr := results.Close(); err == nil {
		err = closeErr
	}
	return tag, err
}

// Query implements DBTX.
func (b projectBinding) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	results, err := b.send(ctx, sql, args)
	if err != nil {
		return nil, err
	}
	rows, err := results.Query()
	if err != nil {
		rows.Close()
		return nil, errors.Join(err, results.Close())
	}
	return &projectRows{Rows: rows, results: results}, nil
}

// QueryRow implements DBTX.
func (b projectBinding) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	results, err := b.send(ctx, sql, args)
	return projectRow{results: results, err: err}
}

// boundBeginner is a binding over a database that begins transactions.
type boundBeginner struct{ projectBinding }

// Begin implements TxBeginner.
func (b boundBeginner) Begin(ctx context.Context) (pgx.Tx, error) {
	beginner, ok := b.db.(TxBeginner)
	if !ok {
		return nil, noTxSupportError("begin")
	}
	tx, err := beginner.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return boundTx{Tx: tx, binding: projectBinding{db: tx, projectID: b.projectID}}, nil
}

// boundTx is a transaction whose statements are bound. It is still a pgx.Tx, so
// code that asks whether a transaction is open gets the same answer.
type boundTx struct {
	pgx.Tx
	binding projectBinding
}

// Exec implements pgx.Tx.
func (t boundTx) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	return t.binding.Exec(ctx, sql, arguments...)
}

// Query implements pgx.Tx.
func (t boundTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return t.binding.Query(ctx, sql, args...)
}

// QueryRow implements pgx.Tx.
func (t boundTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return t.binding.QueryRow(ctx, sql, args...)
}

// Begin implements pgx.Tx with a savepoint that stays bound.
func (t boundTx) Begin(ctx context.Context) (pgx.Tx, error) {
	return boundBeginner{t.binding}.Begin(ctx)
}

// SendBatch implements pgx.Tx with the batch inside the bind.
func (t boundTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	return t.binding.SendBatch(ctx, batch)
}

// CopyFrom implements pgx.Tx. A copy cannot travel inside the bind, so it is
// refused rather than sent under the caller's scope.
func (t boundTx) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, errCannotBind
}
