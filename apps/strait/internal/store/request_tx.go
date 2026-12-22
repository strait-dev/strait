package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The transaction of an API request. A statement whose answer nobody reads (BEGIN, the project
// row level security reads, a savepoint and its release, a timeout, a lock) costs a round trip
// when it is sent alone, and the request holds its connection and its locks for each of them. This
// transaction keeps such statements back and sends them in front of the next one that has an
// answer, or with the commit. The passes of the event relay run on it too (WithDeferringTx).

// errRequestTxEnded refuses a statement that would run after the server ended the transaction.
// Such a statement would commit on its own, and name no project.
var errRequestTxEnded = errors.New("request transaction is not open on its connection")

// requestRollbackTimeout bounds the rollback of a transaction that could not name its project.
const requestRollbackTimeout = 2 * time.Second

// Deferred is a statement whose caller needs to know only that it succeeded before the transaction
// commits.
type Deferred struct {
	SQL  string
	Args []any
	// Rows is how many rows the statement must return or change; 0 takes any number.
	Rows int64
	// Failed, when set, turns the statement's error into the one its caller means.
	Failed func(error) error
}

func (d Deferred) check(tag pgconn.CommandTag, err error) error {
	if err == nil && d.Rows > 0 && tag.RowsAffected() != d.Rows {
		err = fmt.Errorf("statement affected %d rows, not %d: %w", tag.RowsAffected(), d.Rows, pgx.ErrNoRows)
	}
	if err != nil && d.Failed != nil {
		err = d.Failed(err)
	}
	return err
}

// deferrer is a database that can keep a statement back. It reports false when it cannot, and
// the caller then runs the statement.
type deferrer interface {
	deferStatement(ctx context.Context, stmt Deferred) (bool, error)
}

// Defer runs a statement on db. On the transaction of an API request it goes out with the next
// statement that has an answer, so its error comes from that statement or from the commit; the
// statements run in the order they were given either way. On any other database it runs now.
func Defer(ctx context.Context, db DBTX, stmt Deferred) error {
	if d, ok := db.(deferrer); ok {
		if kept, err := d.deferStatement(ctx, stmt); kept || err != nil {
			return err
		}
	}
	return stmt.check(db.Exec(ctx, stmt.SQL, stmt.Args...))
}

// RequestTxOptions says how the transaction of a request gets its connection. The zero value takes
// one as soon as the pool has it, for as long as the statement that needs it may wait.
type RequestTxOptions struct {
	// AcquireTimeout bounds the wait for a connection of the pool.
	AcquireTimeout time.Duration
	// Admit is asked before the connection is taken, and may wait. What it returns runs once, after
	// the connection was given back. Its error refuses the transaction.
	Admit func(context.Context) (leave func(), err error)
	// CommitTimeout bounds the statement of CommitWith, which goes on when the request ends. Zero keeps
	// CommitWith from being used.
	CommitTimeout time.Duration
}

// BeginRequestTx is BeginRequestTxWith with no options.
func BeginRequestTx(ctx context.Context, db TxBeginner, projectID string) (pgx.Tx, error) {
	return BeginRequestTxWith(ctx, db, projectID, RequestTxOptions{})
}

// BeginRequestTxWith begins the transaction of an API request of projectID. No statement reaches a
// table before the transaction names the project for row level security. On a pool the BEGIN and
// the project travel with the first statement of the request, which is also what takes the
// connection: until then the request holds none, and one that sends no statement asks the database
// for nothing. A pool with no connection to give fails that statement and refuses the transaction
// (RequestTxRefusal). A database that is not a pool begins now and reads no options.
func BeginRequestTxWith(ctx context.Context, db TxBeginner, projectID string, opts RequestTxOptions) (pgx.Tx, error) {
	inTrigger := InTriggerContext(ctx)
	ctx = ProjectScopedContext(ctx, projectID)
	if pool, ok := db.(connAcquirer); ok {
		tx := &requestTx{pool: pool, projectID: projectID, inTrigger: inTrigger, opts: opts}
		tx.pending = tx.opening()
		return TxScopedTo(tx, projectID), nil
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		return nil, err
	}
	// A database that scopes each transaction to its context named the project already.
	if held, known := TxProject(tx); known && held == projectID {
		return tx, nil
	}
	if _, err := tx.Exec(ctx, setProjectSQL, projectID); err != nil {
		// The request may be gone, and the connection must not stay in the transaction.
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), requestRollbackTimeout)
		defer cancel()
		return nil, errors.Join(fmt.Errorf("name the project of the request: %w", err), tx.Rollback(rollbackCtx))
	}
	return TxScopedTo(tx, projectID), nil
}

// RequestTxRefusal returns why the transaction of a request got no connection, or nil. Nothing of
// such a transaction reached the database, whatever the code that ran in it made of the error.
func RequestTxRefusal(tx pgx.Tx) error {
	if request, ok := requestTxOf(tx); ok {
		return request.refused
	}
	return nil
}

// CanCommitWith reports whether CommitWith can end tx: it is the transaction of a request that has sent no
// statement and keeps none back.
func CanCommitWith(tx pgx.Tx) bool {
	request, ok := requestTxOf(tx)
	if !ok {
		return false
	}
	return request.opts.CommitTimeout > 0 && request.usable() == nil && !request.begun &&
		len(request.open) == 0 && len(request.pending) == len(request.opening())
}

// CommitWith makes write the whole of tx, which CanCommitWith allows: the statement of write goes out behind the
// one that names the project, and commits in the round trip that carries it. write must change rows with one
// statement at most, and must fail when that statement stored less than it had to.
//
// When write succeeds the work is stored, tx has ended and given its connection back, and nothing may refuse the
// request any more: RequestTxCommitted says so to whoever began tx. When the server refused the statement, or it
// stored nothing, the error comes back and tx goes on as if write had not run. When no answer came, tx has ended
// and RequestTxCommitted reports the outcome as unknown.
func CommitWith(ctx context.Context, tx pgx.Tx, write func(context.Context, DBTX) error) error {
	request, ok := requestTxOf(tx)
	if !ok || !CanCommitWith(tx) {
		return errNotWholeTx
	}
	return request.commitWith(ctx, write)
}

var errNotWholeTx = errors.New("the transaction already has statements, so one statement cannot be all of it")

// RequestTxCommitted reports whether CommitWith ended tx. unknown is the error of a statement that got no answer,
// whose work may or may not be stored.
func RequestTxCommitted(tx pgx.Tx) (ended bool, unknown error) {
	request, ok := requestTxOf(tx)
	if !ok {
		return false, nil
	}
	return request.whole, request.unknown
}

func requestTxOf(tx pgx.Tx) (*requestTx, bool) {
	if marked, ok := tx.(*projectTx); ok {
		tx = marked.Tx
	}
	request, ok := tx.(*requestTx)
	return request, ok
}

// WithDeferringTx is WithTxQueries on a transaction that keeps back what nobody reads the answer
// of: BEGIN, a savepoint and its release, and what Defer or KeepWrites is given. A transaction
// already open is joined with a savepoint. The error of a kept statement comes from a later one, or
// from the commit, and does not say which failed; a caller that must know calls FlushKept.
func (q *Queries) WithDeferringTx(ctx context.Context, fn func(q *Queries) error) error {
	return withTx(ctx, deferringBeginner{db: q.db}, q, fn)
}

type deferringBeginner struct{ db DBTX }

// Begin implements TxBeginner.
func (b deferringBeginner) Begin(ctx context.Context) (pgx.Tx, error) {
	db := b.db
	if routed, ok := db.(*ctxAwareDBTX); ok {
		_, inTx := TxFromContext(ctx)
		if _, scoped := readScopeFromContext(ctx); !inTx && !scoped {
			db = routed.pool
		}
	}
	switch pool := db.(type) {
	case *pgxpool.Pool:
		return beginDeferring(ctx, pool)
	case *ScopedPool:
		own, scope := pool.route(ctx)
		tx, err := beginDeferring(ctx, own)
		if err != nil {
			return nil, err
		}
		if scope != nil {
			tx.pending = append(tx.pending, keptStatement{SQL: scope.SQL, Args: scope.Arguments})
		}
		return TxScopedTo(tx, scopeFrom(ctx).project), nil
	}
	beginner, ok := db.(TxBeginner)
	if !ok {
		return nil, noTxSupportError("begin deferring transaction")
	}
	return beginner.Begin(ctx)
}

func beginDeferring(ctx context.Context, pool connAcquirer) (*requestTx, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	return &requestTx{conn: conn, pending: []keptStatement{{SQL: "begin", begins: true}}}, nil
}

// KeepWrites returns q with its Exec statements kept back where the transaction can keep them.
// It is for writes whose number of rows nobody reads, which is 0 for a kept one.
func (q *Queries) KeepWrites() *Queries { return q.withDB(keptWrites{DBTX: q.db}) }

type keptWrites struct{ DBTX }

// Exec implements DBTX.
func (k keptWrites) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	if d, ok := k.DBTX.(deferrer); ok {
		kept, err := d.deferStatement(ctx, Deferred{SQL: sql, Args: arguments})
		if kept || err != nil {
			return pgconn.CommandTag{}, err
		}
	}
	return k.DBTX.Exec(ctx, sql, arguments...)
}

// flusher is a transaction that can send what it keeps back.
type flusher interface {
	flush(ctx context.Context) error
}

var (
	_ flusher = (*requestTx)(nil)
	_ flusher = (*requestSavepoint)(nil)
	_ flusher = (*projectTx)(nil)
)

// FlushKept sends what the transaction of q keeps back, and returns the error of the first
// statement that fails. On any other database nothing is kept.
func (q *Queries) FlushKept(ctx context.Context) error {
	if tx, ok := q.db.(flusher); ok {
		return tx.flush(ctx)
	}
	return nil
}

// keptStatement is a statement waiting to be sent.
type keptStatement struct {
	Deferred

	begins    bool
	savepoint *requestSavepoint
	// work says the statement was given by a caller, so a commit has to send it.
	work bool
}

// requestTx is the transaction of an API request or a relay pass: a pgx.Tx over a connection of its own. Like any transaction it serves one
// goroutine.
type requestTx struct {
	pool      connAcquirer
	projectID string
	inTrigger bool
	opts      RequestTxOptions
	// conn is nil until the first statement is sent.
	conn *pgxpool.Conn
	// leave is what Admit returned, until it runs.
	leave func()
	// refused is why the transaction got no connection.
	refused error
	pending []keptStatement
	// open holds the savepoints not ended yet, outermost first.
	open   []*requestSavepoint
	begun  bool
	closed bool
	// whole says that CommitWith ended the transaction, and unknown that its statement got no answer.
	whole   bool
	unknown error
	// lost is why the transaction can only roll back: a kept statement did not run and the server
	// did not mark the transaction as failed, so nothing else would stop the commit.
	lost error
}

var (
	_ pgx.Tx   = (*requestTx)(nil)
	_ deferrer = (*requestTx)(nil)
	_ pgx.Tx   = (*requestSavepoint)(nil)
	_ deferrer = (*requestSavepoint)(nil)
)

const (
	pgTxIdle   = 'I'
	pgTxFailed = 'E'
)

// Exec implements pgx.Tx.
func (t *requestTx) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	if len(t.pending) == 0 {
		if err := t.usable(); err != nil {
			return pgconn.CommandTag{}, err
		}
		return t.conn.Exec(ctx, sql, arguments...)
	}
	results, err := t.send(ctx, []*pgx.QueuedQuery{{SQL: sql, Arguments: arguments}})
	if err != nil {
		return pgconn.CommandTag{}, err
	}
	tag, err := results.Exec()
	if closeErr := results.Close(); err == nil {
		err = closeErr
	}
	return tag, err
}

// Query implements pgx.Tx.
func (t *requestTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if len(t.pending) == 0 {
		if err := t.usable(); err != nil {
			return nil, err
		}
		return t.conn.Query(ctx, sql, args...)
	}
	results, err := t.send(ctx, []*pgx.QueuedQuery{{SQL: sql, Arguments: args}})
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

// QueryRow implements pgx.Tx.
func (t *requestTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if len(t.pending) == 0 {
		if err := t.usable(); err != nil {
			return refusedRow{err: err}
		}
		return t.conn.QueryRow(ctx, sql, args...)
	}
	results, err := t.send(ctx, []*pgx.QueuedQuery{{SQL: sql, Arguments: args}})
	return projectRow{results: results, err: err}
}

// SendBatch implements pgx.Tx.
func (t *requestTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	if len(t.pending) == 0 {
		if err := t.usable(); err != nil {
			return failedBatch{err: err}
		}
		return t.conn.SendBatch(ctx, batch)
	}
	results, err := t.send(ctx, batch.QueuedQueries)
	if err != nil {
		return failedBatch{err: err}
	}
	return results
}

// CopyFrom implements pgx.Tx.
func (t *requestTx) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, source pgx.CopyFromSource) (int64, error) {
	if err := t.flush(ctx); err != nil {
		return 0, err
	}
	return t.conn.CopyFrom(ctx, table, columns, source)
}

// Prepare implements pgx.Tx.
func (t *requestTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	if err := t.flush(ctx); err != nil {
		return nil, err
	}
	return t.conn.Conn().Prepare(ctx, name, sql)
}

// LargeObjects implements pgx.Tx. No request uses them, and the pgx type cannot be built over
// another transaction.
func (t *requestTx) LargeObjects() pgx.LargeObjects { return pgx.LargeObjects{} }

// Conn implements pgx.Tx. A statement sent on the connection itself does not wait for the kept
// ones, so nothing but a look at the connection may use it. It is nil before the first statement.
func (t *requestTx) Conn() *pgx.Conn {
	if t.conn == nil {
		return nil
	}
	return t.conn.Conn()
}

// Begin implements pgx.Tx with a savepoint. Its name is its depth: each name is prepared once on
// a connection, so a request that opens many in turn must not make up new ones.
func (t *requestTx) Begin(context.Context) (pgx.Tx, error) {
	if err := t.usable(); err != nil {
		return nil, err
	}
	savepoint := &requestSavepoint{tx: t, name: "sp_" + strconv.Itoa(len(t.open)+1)}
	t.open = append(t.open, savepoint)
	t.pending = append(t.pending, keptStatement{SQL: "savepoint " + savepoint.name, savepoint: savepoint})
	return savepoint, nil
}

// Commit implements pgx.Tx. The kept statements and the commit are one round trip, and the server
// skips the commit when one of them fails. A transaction that did nothing has nothing to commit.
func (t *requestTx) Commit(ctx context.Context) error {
	if t.closed {
		return pgx.ErrTxClosed
	}
	defer t.release()
	if !t.begun && t.lost == nil && !slices.ContainsFunc(t.pending, func(stmt keptStatement) bool { return stmt.work }) {
		return nil
	}
	err := t.checkBeforeCommit(ctx)
	var tag pgconn.CommandTag
	if err == nil {
		tag, err = t.Exec(ctx, "commit")
	}
	if err == nil && tag.String() == "ROLLBACK" {
		err = pgx.ErrTxCommitRollback
	}
	if err != nil {
		// A connection that cannot roll back is closed, and the commit error is the answer.
		_ = t.abandon(ctx)
	}
	return err
}

// Rollback implements pgx.Tx. What was kept is dropped.
func (t *requestTx) Rollback(ctx context.Context) error {
	if t.closed {
		return pgx.ErrTxClosed
	}
	defer t.release()
	return t.abandon(ctx)
}

func (t *requestTx) usable() error {
	switch {
	case t.closed:
		return pgx.ErrTxClosed
	case t.lost != nil:
		return t.lost
	case t.begun && t.conn.Conn().PgConn().TxStatus() == pgTxIdle:
		return errRequestTxEnded
	}
	return nil
}

func (t *requestTx) deferStatement(_ context.Context, stmt Deferred) (bool, error) {
	if err := t.usable(); err != nil {
		return false, err
	}
	t.pending = append(t.pending, keptStatement{Deferred: stmt, work: true})
	return true, nil
}

// connect takes the connection of the transaction for its first statement. A caller that was gone
// before it asked leaves the transaction as it was; any other failure refuses it for good, so that
// code that carries on after the error cannot commit half of the request.
func (t *requestTx) connect(ctx context.Context) error {
	if t.conn != nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if t.opts.Admit != nil {
		leave, err := t.opts.Admit(ctx)
		if err != nil {
			return t.refuse(err)
		}
		t.leave = leave
	}
	// The statement may name a scope or a pool of its own; the transaction keeps the ones it began with.
	ctx = ProjectScopedContext(ctx, t.projectID)
	if t.inTrigger {
		ctx = TriggerContext(ctx)
	}
	if t.opts.AcquireTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, t.opts.AcquireTimeout)
		defer cancel()
	}
	conn, err := t.pool.Acquire(ctx)
	if err != nil {
		t.giveBack()
		return t.refuse(err)
	}
	t.conn = conn
	return nil
}

func (t *requestTx) refuse(err error) error {
	err = fmt.Errorf("take a connection for the request: %w", err)
	t.refused, t.lost = err, err
	return err
}

// send sends the kept statements and then queries in one round trip, and returns the results of
// queries. An error of a kept statement is the error of the call, and queries did not run.
func (t *requestTx) send(ctx context.Context, queries []*pgx.QueuedQuery) (pgx.BatchResults, error) {
	if err := t.usable(); err != nil {
		return nil, err
	}
	if err := t.connect(ctx); err != nil {
		return nil, err
	}
	kept := t.pending
	t.pending = nil
	batch := &pgx.Batch{QueuedQueries: make([]*pgx.QueuedQuery, 0, len(kept)+len(queries))}
	for _, stmt := range kept {
		batch.Queue(stmt.SQL, stmt.Args...)
	}
	batch.QueuedQueries = append(batch.QueuedQueries, queries...)
	results := t.conn.SendBatch(ctx, batch)
	for _, stmt := range kept {
		if err := stmt.check(results.Exec()); err != nil {
			_ = results.Close()
			if t.conn.Conn().PgConn().TxStatus() != pgTxFailed {
				t.lost = err
			}
			return nil, err
		}
		if stmt.begins {
			t.begun = true
		}
		if stmt.savepoint != nil {
			stmt.savepoint.made = true
		}
	}
	return results, nil
}

// flush sends the kept statements on their own, for a call that cannot carry them.
func (t *requestTx) flush(ctx context.Context) error {
	if len(t.pending) == 0 {
		return t.usable()
	}
	results, err := t.send(ctx, nil)
	if err != nil {
		return err
	}
	return results.Close()
}

// checkBeforeCommit sends the kept statements ahead of the commit when one has to affect a number
// of rows: the server stops a commit behind an error, not behind a count.
func (t *requestTx) checkBeforeCommit(ctx context.Context) error {
	if !slices.ContainsFunc(t.pending, func(stmt keptStatement) bool { return stmt.Rows > 0 }) {
		return nil
	}
	return t.flush(ctx)
}

// abandon ends the transaction on the server if one is open there. A connection that cannot do
// it is closed, which ends the transaction too.
func (t *requestTx) abandon(ctx context.Context) error {
	if t.conn == nil {
		return nil
	}
	conn := t.conn.Conn()
	if conn.PgConn().TxStatus() == pgTxIdle {
		return nil
	}
	if _, err := conn.Exec(ctx, "rollback"); err != nil {
		_ = conn.Close(ctx)
		return err
	}
	return nil
}

func (t *requestTx) hasEnded() bool { return t.closed }

func (t *requestTx) release() {
	t.closed, t.pending, t.open = true, nil, nil
	t.giveBack()
}

// giveBack returns the connection to the pool, then leaves the place Admit gave.
func (t *requestTx) giveBack() {
	if t.conn != nil {
		t.conn.Release()
	}
	if t.leave != nil {
		t.leave()
		t.leave = nil
	}
}

// opening is what goes in front of the first statement.
func (t *requestTx) opening() []keptStatement {
	return []keptStatement{
		{SQL: "begin", begins: true},
		{SQL: setProjectSQL, Args: []any{t.projectID}},
	}
}

func (t *requestTx) commitWith(ctx context.Context, write func(context.Context, DBTX) error) error {
	if err := t.connect(ctx); err != nil {
		return err
	}
	// The database may finish a statement nobody waits for, so it does not end with the request.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), t.opts.CommitTimeout)
	defer cancel()
	session := &wholeTxSession{db: t.conn, scope: &pgx.QueuedQuery{SQL: setProjectSQL, Arguments: []any{t.projectID}}}
	err := write(ctx, session)
	if err != nil && session.unanswered == nil {
		return err
	}
	t.whole, t.unknown = true, session.unanswered
	t.release()
	return err
}

// wholeTxSession is the database of CommitWith. It remembers a statement that was sent and not answered.
type wholeTxSession struct {
	scopedSession

	unanswered error
}

// QueryRow implements DBTX.
func (s *wholeTxSession) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return wholeTxRow{row: s.scopedSession.QueryRow(ctx, sql, args...), session: s}
}

type wholeTxRow struct {
	row     pgx.Row
	session *wholeTxSession
}

// Scan implements pgx.Row.
func (r wholeTxRow) Scan(dest ...any) error {
	err := r.row.Scan(dest...)
	if err != nil && !saysNothingStored(err) {
		r.session.unanswered = err
	}
	return err
}

// saysNothingStored reports whether err proves that a statement which commits by itself stored nothing. The
// server refused it, or it never left. A server that ends the session may do so after the commit.
func saysNothingStored(err error) bool {
	if refused, ok := errors.AsType[*pgconn.PgError](err); ok {
		return refused.SeverityUnlocalized == "ERROR"
	}
	return errors.Is(err, pgx.ErrNoRows) || pgconn.SafeToRetry(err)
}

// requestSavepoint is a savepoint of a requestTx.
type requestSavepoint struct {
	tx   *requestTx
	name string
	// made says the server has the savepoint.
	made   bool
	closed bool
}

// Commit implements pgx.Tx: it releases the savepoint with the next statement.
func (s *requestSavepoint) Commit(context.Context) error {
	if err := s.usable(); err != nil {
		return err
	}
	s.end()
	if at := s.keptAt(); at >= 0 && at == len(s.tx.pending)-1 {
		s.tx.pending = s.tx.pending[:at]
		return nil
	}
	s.tx.pending = append(s.tx.pending, keptStatement{SQL: "release savepoint " + s.name})
	return nil
}

// Rollback implements pgx.Tx. A savepoint that was not sent takes what was kept since with it.
func (s *requestSavepoint) Rollback(ctx context.Context) error {
	if s.closed || s.tx.closed {
		return pgx.ErrTxClosed
	}
	s.end()
	if s.tx.lost != nil {
		return s.tx.lost
	}
	if at := s.keptAt(); at >= 0 {
		s.tx.pending = s.tx.pending[:at]
		return nil
	}
	if !s.made {
		// It failed with a statement kept before it, which the transaction cannot undo.
		return fmt.Errorf("roll back to savepoint %s: %w", s.name, pgx.ErrTxCommitRollback)
	}
	s.tx.pending = nil
	_, err := s.tx.Exec(ctx, "rollback to savepoint "+s.name)
	return err
}

// Begin implements pgx.Tx.
func (s *requestSavepoint) Begin(ctx context.Context) (pgx.Tx, error) {
	if s.closed {
		return nil, pgx.ErrTxClosed
	}
	return s.tx.Begin(ctx)
}

// Exec implements pgx.Tx.
func (s *requestSavepoint) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	if s.closed {
		return pgconn.CommandTag{}, pgx.ErrTxClosed
	}
	return s.tx.Exec(ctx, sql, arguments...)
}

// Query implements pgx.Tx.
func (s *requestSavepoint) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	if s.closed {
		return nil, pgx.ErrTxClosed
	}
	return s.tx.Query(ctx, sql, args...)
}

// QueryRow implements pgx.Tx.
func (s *requestSavepoint) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if s.closed {
		return refusedRow{err: pgx.ErrTxClosed}
	}
	return s.tx.QueryRow(ctx, sql, args...)
}

// SendBatch implements pgx.Tx.
func (s *requestSavepoint) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	if s.closed {
		return failedBatch{err: pgx.ErrTxClosed}
	}
	return s.tx.SendBatch(ctx, batch)
}

// CopyFrom implements pgx.Tx.
func (s *requestSavepoint) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, source pgx.CopyFromSource) (int64, error) {
	if s.closed {
		return 0, pgx.ErrTxClosed
	}
	return s.tx.CopyFrom(ctx, table, columns, source)
}

// Prepare implements pgx.Tx.
func (s *requestSavepoint) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	if s.closed {
		return nil, pgx.ErrTxClosed
	}
	return s.tx.Prepare(ctx, name, sql)
}

// LargeObjects implements pgx.Tx.
func (s *requestSavepoint) LargeObjects() pgx.LargeObjects { return s.tx.LargeObjects() }

// Conn implements pgx.Tx.
func (s *requestSavepoint) Conn() *pgx.Conn { return s.tx.Conn() }

func (s *requestSavepoint) hasEnded() bool { return s.tx.closed }

func (s *requestSavepoint) usable() error {
	if s.closed {
		return pgx.ErrTxClosed
	}
	return s.tx.usable()
}

// end closes the savepoint and the ones opened inside it, as the server does.
func (s *requestSavepoint) end() {
	at := slices.Index(s.tx.open, s)
	if at < 0 {
		return
	}
	for _, savepoint := range s.tx.open[at:] {
		savepoint.closed = true
	}
	s.tx.open = s.tx.open[:at]
}

// keptAt is where the savepoint waits to be sent, or -1 once it was sent.
func (s *requestSavepoint) keptAt() int {
	return slices.IndexFunc(s.tx.pending, func(stmt keptStatement) bool { return stmt.savepoint == s })
}

func (s *requestSavepoint) flush(ctx context.Context) error {
	if s.closed {
		return pgx.ErrTxClosed
	}
	return s.tx.flush(ctx)
}

func (s *requestSavepoint) deferStatement(ctx context.Context, stmt Deferred) (bool, error) {
	if s.closed {
		return false, pgx.ErrTxClosed
	}
	return s.tx.deferStatement(ctx, stmt)
}
