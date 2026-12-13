package store

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// A read scope holds a request that only reads to one project without a request
// transaction. Each statement is sent behind the row level security setting in
// one batch: one round trip, which the server runs as one implicit transaction.
// The setting therefore covers that statement and nothing else, so no pooled
// connection ever carries a project to its next user. The setting follows the
// scope of the statement's context, which starts as the request's project.

// ErrReadScopeFixed means code asked to change the row level security project
// under a read scope outside a transaction. There is no session to change, so
// the change would be lost; use a transaction, or ContextAcrossProjects.
var ErrReadScopeFixed = errors.New("the project of a read scope changes only inside a transaction")

const setProjectContextSQL = `SELECT set_config('app.current_project_id', $1, true)`

type readOutcome struct {
	saturated atomic.Bool
	// failure is the first statement that failed.
	failure atomic.Pointer[error]
}

// ReadScope is what one request's reads share.
type ReadScope struct {
	acquireTimeout time.Duration
	// outcome is what happened to the request's statements. Copies of a scope
	// share it.
	outcome *readOutcome
	// from, when set, is the pool the reads run on instead of the one the
	// Queries was built on.
	from DBTX
}

// Saturated reports whether a statement of the request got no connection within
// the acquire budget.
func (s *ReadScope) Saturated() bool { return s.outcome.saturated.Load() }

// Failure returns the error of the first statement of the request that failed,
// or nil. A row that is not there is not a failure, and neither is a statement
// of a transaction the caller rolled back. There is no request transaction for
// a failure to abort, so whoever answers the request asks here.
func (s *ReadScope) Failure() error {
	if err := s.outcome.failure.Load(); err != nil {
		return *err
	}
	return nil
}

// on returns the pool the scope's reads run on.
func (s *ReadScope) on(pool DBTX) DBTX {
	if s.from != nil {
		return s.from
	}
	return pool
}

// record keeps err for Failure and returns it.
func (s *ReadScope) record(err error) error {
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		// A copy, so that a statement that succeeds allocates nothing here.
		failed := err
		s.outcome.failure.CompareAndSwap(nil, &failed)
	}
	return err
}

type readScopeKey struct{}

// ContextWithReadScope returns a context whose statements, on a Queries built by
// NewWithContextRouting, run held to projectID. A statement waits at most
// acquireTimeout for a connection. A transaction on the context takes
// precedence over the scope.
func ContextWithReadScope(ctx context.Context, projectID string, acquireTimeout time.Duration) (context.Context, *ReadScope) {
	scope := &ReadScope{acquireTimeout: acquireTimeout, outcome: &readOutcome{}}
	return context.WithValue(ProjectScopedContext(ctx, projectID), readScopeKey{}, scope), scope
}

// ContextAcrossProjects returns ctx with its reads widened to every project, for
// a read of one organization that its caller has already been allowed to make.
// It reports false when ctx has no read scope to widen.
func ContextAcrossProjects(ctx context.Context) (context.Context, bool) {
	if _, ok := readScopeFromContext(ctx); !ok {
		return ctx, false
	}
	return PlatformContext(ctx, PlatformOrganization), true
}

// ContextReadingFrom returns ctx with the reads of its read scope moved to
// pool, still held to the same project. A context with no read scope is
// returned as it is.
func ContextReadingFrom(ctx context.Context, pool DBTX) context.Context {
	scope, ok := readScopeFromContext(ctx)
	if !ok {
		return ctx
	}
	moved := *scope
	moved.from = pool
	return context.WithValue(ctx, readScopeKey{}, &moved)
}

func readScopeFromContext(ctx context.Context) (*ReadScope, bool) {
	scope, ok := ctx.Value(readScopeKey{}).(*ReadScope)
	return scope, ok
}

// fixedByReadScope reports whether a statement of q on ctx takes its project
// from a read scope, which a set_config of its own cannot change. A Queries
// bound to a transaction changes that transaction, whatever ctx carries.
func (q *Queries) fixedByReadScope(ctx context.Context) bool {
	if _, routed := q.db.(*ctxAwareDBTX); !routed {
		return false
	}
	if _, inTx := TxFromContext(ctx); inTx {
		return false
	}
	_, scoped := readScopeFromContext(ctx)
	return scoped
}

// withinAcquireBudget runs take, which gets a connection, under the scope's
// acquire budget and records that the budget ran out.
func (s *ReadScope) withinAcquireBudget(ctx context.Context, take func(context.Context) error) error {
	acquireCtx, cancel := context.WithTimeout(ctx, s.acquireTimeout)
	defer cancel()
	err := take(acquireCtx)
	if err != nil && ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded) {
		s.outcome.saturated.Store(true)
	}
	return err
}

// scopedStatement is one statement in flight behind its project setting.
type scopedStatement struct {
	conn    *pgxpool.Conn
	results pgx.BatchResults
}

// send queues the project setting and sql on one connection and returns with the
// results positioned at sql. The caller finishes the statement.
func (s *ReadScope) send(ctx context.Context, pool DBTX, sql string, args []any) (*scopedStatement, error) {
	acquirer, ok := pool.(connAcquirer)
	if !ok {
		return nil, s.record(fmt.Errorf("scoped read: %T lends no connection", pool))
	}
	var conn *pgxpool.Conn
	if err := s.withinAcquireBudget(ctx, func(ctx context.Context) (err error) {
		conn, err = acquirer.Acquire(ctx)
		return err
	}); err != nil {
		return nil, s.record(fmt.Errorf("scoped read: acquire connection: %w", err))
	}

	batch := &pgx.Batch{}
	setting := settingFor(ctx)
	batch.Queue(setting.SQL, setting.Arguments...)
	batch.Queue(sql, args...)
	statement := &scopedStatement{conn: conn, results: conn.SendBatch(ctx, batch)}
	if _, err := statement.results.Exec(); err != nil {
		// The first error of the batch is the one to report.
		_ = statement.finish()
		return nil, s.record(err)
	}
	return statement, nil
}

// finish reads the rest of the batch, which is where a failed implicit commit
// shows, and returns the connection to the pool.
func (s *scopedStatement) finish() error {
	err := s.results.Close()
	s.conn.Release()
	return err
}

func (s *ReadScope) exec(ctx context.Context, pool DBTX, sql string, args []any) (pgconn.CommandTag, error) {
	statement, err := s.send(ctx, pool, sql, args)
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	tag, err := statement.results.Exec()
	if finishErr := statement.finish(); err == nil {
		err = finishErr
	}
	return tag, s.record(err)
}

func (s *ReadScope) query(ctx context.Context, pool DBTX, sql string, args []any) (pgx.Rows, error) {
	statement, err := s.send(ctx, pool, sql, args)
	if err != nil {
		return nil, err
	}
	rows, err := statement.results.Query()
	if err != nil {
		_ = statement.finish()
		return nil, s.record(err)
	}
	return &scopedRows{Rows: rows, statement: statement, scope: s}, nil
}

func (s *ReadScope) queryRow(ctx context.Context, pool DBTX, sql string, args []any) pgx.Row {
	statement, err := s.send(ctx, pool, sql, args)
	if err != nil {
		return scopedRow{err: err}
	}
	return scopedRow{statement: statement, row: statement.results.QueryRow(), scope: s}
}

// begin opens a transaction held to the context's scope, for a read that needs
// one. A ScopedPool names the scope itself as it begins.
func (s *ReadScope) begin(ctx context.Context, pool DBTX, begin func(context.Context) (pgx.Tx, error)) (pgx.Tx, error) {
	var tx pgx.Tx
	if err := s.withinAcquireBudget(ctx, func(ctx context.Context) (err error) {
		tx, err = begin(ctx)
		return err
	}); err != nil {
		return nil, s.record(err)
	}
	if _, scoped := pool.(*ScopedPool); scoped {
		return tx, nil
	}
	setting := settingFor(ctx)
	//nolint:nilaway // a nil error from begin means the transaction is set
	if _, err := tx.Exec(ctx, setting.SQL, setting.Arguments...); err != nil {
		rollbackTx(ctx, tx)
		return nil, s.record(fmt.Errorf("set project context: %w", err))
	}
	return scopedTx{Tx: tx, scope: s}, nil
}

// scopedTx records a commit that failed. A statement that failed inside the
// transaction makes its commit fail, so nothing else of it needs watching.
type scopedTx struct {
	pgx.Tx

	scope *ReadScope
}

func (t scopedTx) Commit(ctx context.Context) error {
	return t.scope.record(t.Tx.Commit(ctx))
}

func (t scopedTx) hasEnded() bool { return txHasEnded(t.Tx) }

// settingFor is the statement that names the scope of ctx. A context that names
// no project names the empty one, which reaches no tenant row.
func settingFor(ctx context.Context) pgx.QueuedQuery {
	if _, platform := PlatformReasonFrom(ctx); platform {
		return pgx.QueuedQuery{SQL: enterPlatformSQL}
	}
	project, _ := ScopedProject(ctx)
	return pgx.QueuedQuery{SQL: setProjectContextSQL, Arguments: []any{project}}
}

// scopedRows returns the connection once the rows are read or closed.
type scopedRows struct {
	pgx.Rows

	statement *scopedStatement
	scope     *ReadScope
	finishErr error
}

func (r *scopedRows) Next() bool {
	if r.Rows.Next() {
		return true
	}
	r.Close()
	return false
}

func (r *scopedRows) Close() {
	if r.statement == nil {
		return
	}
	r.Rows.Close()
	r.finishErr = r.statement.finish()
	r.statement = nil
	_ = r.scope.record(r.Err())
}

func (r *scopedRows) Err() error {
	if err := r.Rows.Err(); err != nil {
		return err
	}
	return r.finishErr
}

// scopedRow returns the connection when it is scanned.
type scopedRow struct {
	statement *scopedStatement
	row       pgx.Row
	scope     *ReadScope
	err       error
}

func (r scopedRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	err := r.row.Scan(dest...)
	if finishErr := r.statement.finish(); err == nil {
		err = finishErr
	}
	return r.scope.record(err)
}
