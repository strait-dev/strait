package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// sessionState is the project a transaction's session names, as far as the code
// that began the transaction knows. It is shared by the transaction and its
// savepoints, which see one session.
type sessionState struct {
	project string
	known   bool
}

// scopeTx is a transaction that knows the project its session names.
type scopeTx interface {
	pgx.Tx
	sessionScope() (project string, known bool)
}

// projectTx is a transaction begun for one project, or moved to one by its
// caller. Binds and scope checks read what it knows, so a write for the project
// of the transaction costs no statement to bind. Whatever changes the session's
// project through the transaction updates what it knows; anything it cannot
// follow makes the project unknown, and the writes of the transaction then bind
// the way they do on a transaction that knows nothing.
type projectTx struct {
	pgx.Tx

	state *sessionState
	// savepoint marks a nested transaction, and began is what its session named
	// when it began, which is what rolling it back returns to.
	savepoint bool
	began     sessionState
}

var (
	_ scopeTx  = (*projectTx)(nil)
	_ deferrer = (*projectTx)(nil)
)

// TxScopedTo returns tx marked as one whose session names projectID, for a
// caller that has set it. A transaction that already tracks its project is
// updated instead of wrapped again.
func TxScopedTo(tx pgx.Tx, projectID string) pgx.Tx {
	if marked, ok := tx.(*projectTx); ok {
		marked.state.project, marked.state.known = projectID, true
		return marked
	}
	return &projectTx{Tx: tx, state: &sessionState{project: projectID, known: true}}
}

// TxProject returns the project the session of tx names, if tx knows it. A
// transaction that was not begun for a project knows nothing.
func TxProject(tx pgx.Tx) (project string, known bool) {
	if marked, ok := tx.(scopeTx); ok {
		return marked.sessionScope()
	}
	return "", false
}

// namesScope reports whether sql changes the project or the platform scope of the
// session.
func namesScope(sql string) bool {
	return sql == setProjectContextSQL || sql == restoreScopeSQL || sql == enterPlatformSQL
}

// Exec implements pgx.Tx.
func (t *projectTx) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	tag, err := t.Tx.Exec(ctx, sql, arguments...)
	switch {
	case err != nil && namesScope(sql):
		t.state.known = false
	case err == nil:
		t.followExec(sql, arguments)
	}
	return tag, err
}

// Query implements pgx.Tx. A scope statement sent this way is not followed.
func (t *projectTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if namesScope(sql) {
		t.state.known = false
	}
	return t.Tx.Query(ctx, sql, args...)
}

// QueryRow implements pgx.Tx.
func (t *projectTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if namesScope(sql) {
		t.state.known = false
	}
	return t.Tx.QueryRow(ctx, sql, args...)
}

// SendBatch implements pgx.Tx. The statements of a bind put back what they
// found, so they leave what the transaction knows as it is; any other that
// names a scope makes it unknown.
func (t *projectTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	for _, query := range batch.QueuedQueries {
		if namesScope(query.SQL) {
			t.state.known = false
		}
	}
	return t.Tx.SendBatch(ctx, batch)
}

// Begin implements pgx.Tx with a savepoint of the same session.
func (t *projectTx) Begin(ctx context.Context) (pgx.Tx, error) {
	nested, err := t.Tx.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &projectTx{Tx: nested, state: t.state, savepoint: true, began: *t.state}, nil
}

// Rollback implements pgx.Tx.
func (t *projectTx) Rollback(ctx context.Context) error {
	err := t.Tx.Rollback(ctx)
	switch {
	case !t.savepoint || errors.Is(err, pgx.ErrTxClosed):
		// A savepoint that ended earlier undoes nothing now.
	case err != nil:
		t.state.known = false
	default:
		*t.state = t.began
	}
	return err
}

// deferStatement keeps a statement back when the transaction under this one can.
func (t *projectTx) deferStatement(ctx context.Context, stmt Deferred) (bool, error) {
	inner, ok := t.Tx.(deferrer)
	if !ok || namesScope(stmt.SQL) {
		return false, nil
	}
	return inner.deferStatement(ctx, stmt)
}

// flush sends what the transaction under this one keeps back.
func (t *projectTx) flush(ctx context.Context) error {
	if inner, ok := t.Tx.(flusher); ok {
		return inner.flush(ctx)
	}
	return nil
}

func (t *projectTx) hasEnded() bool { return txHasEnded(t.Tx) }

func (t *projectTx) sessionScope() (string, bool) { return t.state.project, t.state.known }

// followExec updates what the transaction knows after a statement that ran
// through Exec, where the arguments say what it named.
func (t *projectTx) followExec(sql string, args []any) {
	switch sql {
	case setProjectContextSQL, restoreScopeSQL:
		if len(args) > 0 {
			if project, ok := args[0].(string); ok {
				t.state.project, t.state.known = project, true
				return
			}
		}
		t.state.known = false
	case enterPlatformSQL:
		t.state.known = false
	}
}

// appliesContextScope reports whether db names the scope of each statement's
// context itself, so that a statement of a context that names a project needs no
// bind to that project.
func appliesContextScope(db DBTX) bool {
	if routed, ok := db.(*ctxAwareDBTX); ok {
		db = routed.pool
	}
	scoped, ok := db.(interface{ appliesContextScope() bool })
	return ok && scoped.appliesContextScope()
}
