package store

import (
	"context"
	"errors"
	"fmt"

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
func (q *Queries) forWrite(_ context.Context, scope TenantScope) (bound *Queries, projectID, environmentID string, err error) {
	projectID, environmentID, err = bindScope(scope)
	if err != nil {
		return q, "", "", err
	}
	return q.boundTo(projectID), projectID, environmentID, nil
}

// boundTo returns queries that name projectID around every statement, including
// those of transactions begun through them.
func (q *Queries) boundTo(projectID string) *Queries {
	return q.bound(projectBinding{projectID: projectID})
}

// bound returns queries that run through binding, over the database q holds
// without the binding it already has.
func (q *Queries) bound(binding projectBinding) *Queries {
	db := unbound(q.db)
	binding.db = db
	switch inner := db.(type) {
	case pgx.Tx:
		return q.withDB(boundTx{Tx: inner, binding: binding})
	case TxBeginner:
		return q.withDB(boundBeginner{binding})
	default:
		return q.withDB(binding)
	}
}

// forRecord returns the queries a write of a record runs on: the record names
// its own project, in a struct a caller built, so unlike a scope it is data and
// not authority. The project binds around every statement like forWrite, except
// that a context that already names another project refuses the write instead of
// being overridden, so a record carrying a project its caller was not acting for
// is turned back here as row level security would turn it back. A context that
// names none (a platform reason, or no scope at all) takes the record's project,
// except inside a transaction whose session already names another project: that
// session is left alone, and the policy turns the record back.
// A record with no project is left as it is: the statement fails or does not
// care, as it did before. A refused write fails at its first statement with
// ErrScopeMismatch.
func (q *Queries) forRecord(ctx context.Context, projectID string) *Queries {
	if projectID == "" {
		return q
	}
	if held, ok := ScopedProject(ctx); ok && held != projectID {
		return q.withDB(refusedDB{err: fmt.Errorf("write of a record of another project: %w", ErrScopeMismatch)})
	}
	return q.bound(projectBinding{projectID: projectID, soft: true})
}

// refusedDB fails every statement and transaction with its error.
type refusedDB struct{ err error }

var (
	_ DBTX       = refusedDB{}
	_ TxBeginner = refusedDB{}
)

// Exec implements DBTX.
func (d refusedDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, d.err
}

// Query implements DBTX.
func (d refusedDB) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, d.err }

// QueryRow implements DBTX.
func (d refusedDB) QueryRow(context.Context, string, ...any) pgx.Row { return refusedRow(d) }

// Begin implements TxBeginner.
func (d refusedDB) Begin(context.Context) (pgx.Tx, error) { return nil, d.err }

type refusedRow struct{ err error }

// Scan implements pgx.Row.
func (r refusedRow) Scan(...any) error { return r.err }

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

// The statements of a bind are not the ones that name a scope for the session
// (setProjectContextSQL, setProjectSQL), so a transaction that tracks its project
// can tell the two apart.
const (
	saveProjectSQL    = "SELECT set_config('app.caller_project_id', COALESCE(current_setting('app.current_project_id', true), ''), true)"
	bindProjectSQL    = "SELECT set_config('app.current_project_id', $1, true) /* bind */"
	restoreProjectSQL = "SELECT set_config('app.current_project_id', current_setting('app.caller_project_id'), true)"
	// bindFreeProjectSQL names the project only when the session names none or
	// the same one, so a record of another project reaches the policy unchanged.
	bindFreeProjectSQL = "SELECT set_config('app.current_project_id', $1, true) " +
		"WHERE COALESCE(current_setting('app.caller_project_id', true), '') IN ('', $1) /* bind */"
)

// projectBinding names the project around each statement. A batch is one
// transaction, or part of the open one, so neither setting reaches the
// connection's next user. What the bind costs depends on what the session
// already names:
//
//   - the session names the project (a request transaction of that project, or a
//     pool that scopes the context to it): nothing is added.
//   - a transaction whose project is known names it, and puts it back.
//   - a transaction whose project is not known saves the caller's, names the
//     project and puts the caller's back.
//   - a statement outside a transaction names the project; the batch ends with
//     its own transaction, so there is nothing to put back.
type projectBinding struct {
	db        DBTX
	projectID string
	// soft leaves a session that names another project as it is, for a record
	// whose project is data (forRecord).
	soft bool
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
		rows.Close() //nolint:nilaway // pgx returns non-nil closed rows alongside a query error
		return nil, errors.Join(err, results.Close())
	}
	return &projectRows{Rows: rows, results: results}, nil
}

// QueryRow implements DBTX.
func (b projectBinding) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	results, err := b.send(ctx, sql, args)
	return projectRow{results: results, err: err}
}

// deferStatement keeps a statement back when it needs no bind, which the session already naming
// the project means.
func (b projectBinding) deferStatement(ctx context.Context, stmt Deferred) (bool, error) {
	inner, ok := b.db.(deferrer)
	if !ok {
		return false, nil
	}
	if before, after := b.plan(ctx); len(before)+len(after) > 0 {
		return false, nil
	}
	return inner.deferStatement(ctx, stmt)
}

// send returns the results of the statement. Closing them reads what follows it.
func (b projectBinding) send(ctx context.Context, sql string, args []any) (pgx.BatchResults, error) {
	return b.sendAll(ctx, []*pgx.QueuedQuery{{SQL: sql, Arguments: args}})
}

// sessionOf reports what the statements of ctx run under: whether they run in
// a transaction, and the project its session names when that is known.
func (b projectBinding) sessionOf(ctx context.Context) (project string, known, inTx bool) {
	var tx pgx.Tx
	switch db := b.db.(type) {
	case *ctxAwareDBTX:
		held, ok := TxFromContext(ctx)
		if !ok {
			return "", false, false
		}
		tx = held
	case pgx.Tx:
		tx = db
	default:
		return "", false, false
	}
	project, known = TxProject(tx)
	return project, known, true
}

// plan returns the statements to send before the caller's and after them.
func (b projectBinding) plan(ctx context.Context) (before, after []*pgx.QueuedQuery) {
	bind := &pgx.QueuedQuery{SQL: bindProjectSQL, Arguments: []any{b.projectID}}
	session, known, inTx := b.sessionOf(ctx)
	switch {
	case inTx && known:
		if session == b.projectID || (b.soft && session != "") {
			return nil, nil
		}
		return []*pgx.QueuedQuery{bind}, []*pgx.QueuedQuery{{SQL: bindProjectSQL, Arguments: []any{session}}}
	case inTx:
		if b.soft {
			bind = &pgx.QueuedQuery{SQL: bindFreeProjectSQL, Arguments: []any{b.projectID}}
		}
		return []*pgx.QueuedQuery{{SQL: saveProjectSQL}, bind}, []*pgx.QueuedQuery{{SQL: restoreProjectSQL}}
	default:
		if held, ok := ScopedProject(ctx); ok && held == b.projectID && appliesContextScope(b.db) {
			return nil, nil
		}
		return []*pgx.QueuedQuery{bind}, nil
	}
}

// sendAll sends queries inside the bind and returns their results. Closing them
// reads what follows the queries.
func (b projectBinding) sendAll(ctx context.Context, queries []*pgx.QueuedQuery) (pgx.BatchResults, error) {
	sender, ok := b.db.(batchSender)
	if !ok {
		return nil, errCannotBind
	}
	before, after := b.plan(ctx)
	batch := pgx.Batch{QueuedQueries: make([]*pgx.QueuedQuery, 0, len(before)+len(queries)+len(after))}
	batch.QueuedQueries = append(append(append(batch.QueuedQueries, before...), queries...), after...)
	results := sender.SendBatch(ctx, &batch)
	for range before {
		if _, err := results.Exec(); err != nil {
			return nil, errors.Join(err, results.Close())
		}
	}
	return results, nil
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
	inner := b.projectBinding
	inner.db = tx
	return boundTx{Tx: tx, binding: inner}, nil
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

func (t boundTx) deferStatement(ctx context.Context, stmt Deferred) (bool, error) {
	return t.binding.deferStatement(ctx, stmt)
}

// sessionScope implements scopeTx: a bind puts back what it found, so the
// session names what it did before.
func (t boundTx) sessionScope() (string, bool) { return TxProject(t.Tx) }
