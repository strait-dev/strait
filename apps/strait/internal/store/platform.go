package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"strait/internal/config"
)

// Row level security shows a session the rows of the project it names. A context
// says which scope its work runs in: one project, or every project. Every
// statement and transaction it begins through a ScopedPool carries that scope. A
// transaction that names a project is held to it on any pool.
//
// The dispatch and background pools connect with the platform scope on, so work
// on them spans projects unless it names one. Every other pool reaches a tenant
// row only for a statement whose context says which.

// platformSetting is the session setting that, with no project named, lets a
// session reach every project's rows. See rls_platform() in the migrations.
const platformSetting = "app.platform_scope"

// PlatformReason is why some work runs across projects. Only this package makes
// one, so the list below is every reason the server has.
type PlatformReason struct{ name string }

// String implements fmt.Stringer.
func (r PlatformReason) String() string { return r.name }

var (
	// PlatformExecutor claims, dispatches and finishes the runs of any project.
	PlatformExecutor = PlatformReason{name: "executor"}
	// PlatformScheduler runs the timers and sweeps: cron, retries, reaping,
	// retention, partitions, budgets and the queue's own upkeep.
	PlatformScheduler = PlatformReason{name: "scheduler"}
	// PlatformPipeline advances the steps of any project's pipeline runs.
	PlatformPipeline = PlatformReason{name: "pipeline"}
	// PlatformRelay publishes the outbox of every project.
	PlatformRelay = PlatformReason{name: "relay"}
	// PlatformDelivery sends webhooks, notifications and log drains.
	PlatformDelivery = PlatformReason{name: "delivery"}
	// PlatformAudit is the Record writer, which appends the entries of many
	// projects in one batch.
	PlatformAudit = PlatformReason{name: "audit"}
	// PlatformWorkerStream is the gRPC worker plane's own upkeep: the sweeps and
	// syncs of connected workers. A worker session itself runs under the project
	// of its API key.
	PlatformWorkerStream = PlatformReason{name: "worker_stream"}
	// PlatformMonitoring is startup work, health probes and metric samples.
	PlatformMonitoring = PlatformReason{name: "monitoring"}
	// PlatformCredential finds the project a presented credential belongs to,
	// which is not known until it is found.
	PlatformCredential = PlatformReason{name: "credential"}
	// PlatformOperator is a request of the internal secret that names no
	// project.
	PlatformOperator = PlatformReason{name: "operator"}
	// PlatformOrganization reads or writes across the projects of one
	// organization, for a caller already allowed over that organization.
	PlatformOrganization = PlatformReason{name: "organization"}
)

type scopeContextKey struct{}

// contextScope is what a context asks for: one project, or every project. Its
// zero value asks for neither.
type contextScope struct {
	project  string
	platform PlatformReason
}

func scopeFrom(ctx context.Context) contextScope {
	scope, _ := ctx.Value(scopeContextKey{}).(contextScope)
	return scope
}

// PlatformContext marks ctx as work that spans projects: statements that run
// outside a transaction, and transactions begun with it, reach every project. A
// transaction already on ctx decides its own scope. The last scope put on a
// context wins.
func PlatformContext(ctx context.Context, reason PlatformReason) context.Context {
	if reason.name == "" {
		return ctx
	}
	return context.WithValue(ctx, scopeContextKey{}, contextScope{platform: reason})
}

// PlatformReasonFrom returns why ctx spans projects, if it does.
func PlatformReasonFrom(ctx context.Context) (PlatformReason, bool) {
	scope := scopeFrom(ctx)
	return scope.platform, scope.platform.name != ""
}

// ProjectScopedContext marks ctx as work for one project: statements that run
// outside a transaction, and transactions begun with it, name projectID. A
// transaction already on ctx decides its own scope. An empty projectID leaves
// ctx with no scope at all.
func ProjectScopedContext(ctx context.Context, projectID string) context.Context {
	return context.WithValue(ctx, scopeContextKey{}, contextScope{project: projectID})
}

// ScopedProject returns the project ctx is scoped to, if it is.
func ScopedProject(ctx context.Context) (string, bool) {
	project := scopeFrom(ctx).project
	return project, project != ""
}

// ScopedPool runs each statement under the scope its context names. Work for one
// project, and work that names no scope, runs on the path's own pool. Work that
// spans projects runs on the platform pool.
type ScopedPool struct {
	own      *pgxpool.Pool
	platform *pgxpool.Pool
	// trigger serves the work of a TriggerContext in place of own. It is nil when
	// triggers have no pool apart.
	trigger *pgxpool.Pool
	// platformSessions says the platform pool's sessions have the platform
	// scope already. Otherwise each statement and transaction names it.
	platformSessions bool
}

var (
	_ DBTX              = (*ScopedPool)(nil)
	_ TxBeginner        = (*ScopedPool)(nil)
	_ TxBeginnerOptions = (*ScopedPool)(nil)
	_ connAcquirer      = (*ScopedPool)(nil)
)

// NewScopedPool routes between the two pools, which may be one pool.
// platformSessions is the class of the platform pool's SpansProjects. The caller
// closes the pools.
func NewScopedPool(own, platform *pgxpool.Pool, platformSessions bool) *ScopedPool {
	return &ScopedPool{own: own, platform: platform, platformSessions: platformSessions}
}

// WithTriggerPool sends the work of a TriggerContext to pool instead of the path's
// own pool, with the same scope. The caller closes the pool.
func (p *ScopedPool) WithTriggerPool(pool *pgxpool.Pool) *ScopedPool {
	p.trigger = pool
	return p
}

type triggerContextKey struct{}

// TriggerContext marks ctx as work of a request that creates runs. Everything the
// request does on its path's own pool then runs on the trigger pool, so it holds
// connections of one pool only: see specs/path-pools.
func TriggerContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, triggerContextKey{}, true)
}

// InTriggerContext reports whether ctx was marked by TriggerContext.
func InTriggerContext(ctx context.Context) bool {
	marked, _ := ctx.Value(triggerContextKey{}).(bool)
	return marked
}

const (
	setProjectSQL = "SELECT set_config('app.current_project_id', $1, true)"
	// restoreScopeSQL puts back the project and the platform scope a transaction
	// had before it entered the platform scope.
	restoreScopeSQL = `SELECT set_config('app.current_project_id', $1, true),
		set_config('app.platform_scope', $2, true)`
	// enterPlatformSQL lets one transaction reach every project.
	enterPlatformSQL = `SELECT set_config('app.platform_scope', 'on', true),
		set_config('app.current_project_id', '', true)`
)

// Exec implements DBTX.
func (p *ScopedPool) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	pool, scope := p.route(ctx)
	if scope == nil {
		return pool.Exec(ctx, sql, arguments...)
	}
	return scopedSession{pool, scope}.Exec(ctx, sql, arguments...)
}

// Query implements DBTX.
func (p *ScopedPool) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	pool, scope := p.route(ctx)
	if scope == nil {
		return pool.Query(ctx, sql, args...)
	}
	return scopedSession{pool, scope}.Query(ctx, sql, args...)
}

// QueryRow implements DBTX.
func (p *ScopedPool) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	pool, scope := p.route(ctx)
	if scope == nil {
		return pool.QueryRow(ctx, sql, args...)
	}
	return scopedSession{pool, scope}.QueryRow(ctx, sql, args...)
}

// Begin implements TxBeginner.
func (p *ScopedPool) Begin(ctx context.Context) (pgx.Tx, error) {
	return p.BeginTx(ctx, pgx.TxOptions{})
}

// BeginTx implements TxBeginnerOptions. A transaction names its scope in the
// same round trip as BEGIN.
func (p *ScopedPool) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	pool, scope := p.route(ctx)
	if scope == nil {
		tx, err := pool.BeginTx(ctx, opts)
		if err != nil {
			return nil, err
		}
		// A session that is given no scope names no project: its settings last for a
		// transaction, and nothing here sets one. Saying so lets a write bound to a
		// project put back '' after it without first reading and saving what the
		// session named.
		return TxScopedTo(tx, ""), nil
	}
	var batch pgx.Batch
	batch.BeginTx(opts)
	batch.Queue(scope.SQL, scope.Arguments...)
	results := pool.SendBatch(ctx, &batch)
	tx := results.Tx()
	if err := results.Close(); err != nil {
		return nil, errors.Join(fmt.Errorf("begin scoped transaction: %w", err), tx.Rollback(ctx))
	}
	// The session names the project the context names, or none at all for work
	// that spans projects.
	return TxScopedTo(tx, scopeFrom(ctx).project), nil
}

// SendBatch sends the batch on the pool ctx picks. A scoped batch runs in the
// one transaction the protocol gives it, which names the scope first.
func (p *ScopedPool) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	pool, scope := p.route(ctx)
	if scope == nil {
		return pool.SendBatch(ctx, batch)
	}
	results, err := sendScoped(ctx, pool, scope, batch.QueuedQueries)
	if err != nil {
		return failedBatch{err: err}
	}
	return results
}

// CopyFrom copies rows on the pool ctx picks.
func (p *ScopedPool) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, source pgx.CopyFromSource) (int64, error) {
	pool, scope := p.route(ctx)
	if scope == nil {
		return pool.CopyFrom(ctx, table, columns, source)
	}
	var copied int64
	err := pgx.BeginTxFunc(ctx, p, pgx.TxOptions{}, func(tx pgx.Tx) error {
		var err error
		copied, err = tx.CopyFrom(ctx, table, columns, source)
		return err
	})
	return copied, err
}

// Acquire takes a connection of the pool ctx picks. No scope is named on it: a
// session setting would outlive the work behind a pooler, so its holder names
// the scope in each transaction.
func (p *ScopedPool) Acquire(ctx context.Context) (*pgxpool.Conn, error) {
	pool, _ := p.route(ctx)
	return pool.Acquire(ctx)
}

// route returns the pool for ctx, and the statement that names its scope on a
// session of that pool, if one is needed.
func (p *ScopedPool) route(ctx context.Context) (*pgxpool.Pool, *pgx.QueuedQuery) {
	scope := scopeFrom(ctx)
	switch {
	case scope.platform == PlatformCredential:
		// Authentication of every request must not wait on background work, so
		// it stays on the path's own pool.
		return p.ownFor(ctx), &pgx.QueuedQuery{SQL: enterPlatformSQL}
	case scope.platform.name != "":
		if p.platformSessions {
			return p.platform, nil
		}
		return p.platform, &pgx.QueuedQuery{SQL: enterPlatformSQL}
	case scope.project != "":
		return p.ownFor(ctx), &pgx.QueuedQuery{SQL: setProjectSQL, Arguments: []any{scope.project}}
	default:
		return p.ownFor(ctx), nil
	}
}

// ownFor returns the pool of the path for ctx: the trigger pool for the work of a
// trigger, when there is one.
func (p *ScopedPool) ownFor(ctx context.Context) *pgxpool.Pool {
	if p.trigger != nil && InTriggerContext(ctx) {
		return p.trigger
	}
	return p.own
}

// appliesContextScope reports that each statement runs under the scope its
// context names.
func (p *ScopedPool) appliesContextScope() bool { return true }

// sendScoped sends queries behind the statement that names their scope, all in
// the one transaction a batch runs in, and returns the results of queries. A
// batch that queues its own BEGIN keeps the scope, but its results hold no Tx.
func sendScoped(ctx context.Context, pool batchSender, scope *pgx.QueuedQuery, queries []*pgx.QueuedQuery) (pgx.BatchResults, error) {
	scoped := &pgx.Batch{QueuedQueries: make([]*pgx.QueuedQuery, 0, len(queries)+1)}
	scoped.QueuedQueries = append(append(scoped.QueuedQueries, scope), queries...)
	results := pool.SendBatch(ctx, scoped)
	if _, err := results.Exec(); err != nil {
		return nil, errors.Join(err, results.Close())
	}
	return results, nil
}

// scopedSession sends each statement behind the one that names its scope, so each is a transaction of its own
// that commits in the round trip that carries it.
type scopedSession struct {
	db    batchSender
	scope *pgx.QueuedQuery
}

var _ DBTX = scopedSession{}

// Exec implements DBTX.
func (s scopedSession) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	results, err := sendScoped(ctx, s.db, s.scope, []*pgx.QueuedQuery{{SQL: sql, Arguments: arguments}})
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
func (s scopedSession) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	results, err := sendScoped(ctx, s.db, s.scope, []*pgx.QueuedQuery{{SQL: sql, Arguments: args}})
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
func (s scopedSession) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	results, err := sendScoped(ctx, s.db, s.scope, []*pgx.QueuedQuery{{SQL: sql, Arguments: args}})
	return projectRow{results: results, err: err}
}

// projectRow scans the one row of a scoped statement and ends its batch, which
// is where a failed commit is reported.
type projectRow struct {
	results pgx.BatchResults
	err     error
}

// Scan implements pgx.Row.
func (r projectRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	err := r.results.QueryRow().Scan(dest...)
	if closeErr := r.results.Close(); err == nil {
		err = closeErr
	}
	return err
}

// projectRows is the rows of a scoped statement. Closing them ends the batch.
type projectRows struct {
	pgx.Rows

	results pgx.BatchResults
	closed  bool
	err     error
}

// Next implements pgx.Rows.
func (r *projectRows) Next() bool {
	if r.Rows.Next() {
		return true
	}
	r.Close()
	return false
}

// Close implements pgx.Rows.
func (r *projectRows) Close() {
	if r.closed {
		return
	}
	r.closed = true
	r.Rows.Close()
	r.err = r.results.Close()
}

// Err implements pgx.Rows.
func (r *projectRows) Err() error {
	if err := r.Rows.Err(); err != nil {
		return err
	}
	return r.err
}

// failedBatch answers every result of a batch that could not be sent.
type failedBatch struct{ err error }

func (b failedBatch) Exec() (pgconn.CommandTag, error) { return pgconn.CommandTag{}, b.err }
func (b failedBatch) Query() (pgx.Rows, error)         { return nil, b.err }
func (b failedBatch) QueryRow() pgx.Row                { return projectRow{err: b.err} }
func (b failedBatch) Close() error                     { return b.err }
func (b failedBatch) Tx() pgx.Tx                       { return nil }

// platformSessions returns cfg pointed at the connection of a pool whose
// sessions span projects. With DATABASE_PLATFORM_URL its role carries the
// platform setting. Without it the pool connects directly to PostgreSQL and asks
// for the setting as it connects, which a transaction-mode pooler would not
// carry to the server connection.
func platformSessions(base *config.Config) config.Config {
	cfg := *base
	switch {
	case cfg.DatabasePlatformURL != "":
		cfg.DatabaseURL = cfg.DatabasePlatformURL
	case cfg.DatabaseDirectURL != "":
		cfg.DatabaseURL = cfg.DatabaseDirectURL
		cfg.DBPgBouncerMode = false
	}
	return cfg
}

// ErrPlatformScope means a pool does not have the scope the server relies on.
var ErrPlatformScope = errors.New("database pool has the wrong scope")

// CheckPoolScope refuses to go on unless a pool of class reaches every project
// exactly when its class says it does. A platform pool without the scope would
// stop all background work without an error; any other pool with it would undo
// tenant isolation.
func CheckPoolScope(ctx context.Context, class PoolClass, db DBTX) error {
	var on bool
	if err := db.QueryRow(ctx, `SELECT rls_platform()`).Scan(&on); err != nil {
		return fmt.Errorf("read %s pool scope: %w", class, err)
	}
	switch {
	case on == class.SpansProjects():
		return nil
	case on:
		return fmt.Errorf("%w: %s sessions have %s on; remove it from the role of DATABASE_URL",
			ErrPlatformScope, class, platformSetting)
	default:
		return fmt.Errorf("%w: %s sessions do not have %s on; behind a pooler set it on the role of DATABASE_PLATFORM_URL",
			ErrPlatformScope, class, platformSetting)
	}
}

// EnterPlatformScope lets the transaction q runs on reach every project, until
// it ends or names a project again.
func (q *Queries) EnterPlatformScope(ctx context.Context) error {
	if q.fixedByReadScope(ctx) {
		return ErrReadScopeFixed
	}
	if _, err := q.db.Exec(ctx, enterPlatformSQL); err != nil {
		return fmt.Errorf("enter platform scope: %w", err)
	}
	return nil
}

// acrossOrganization runs a statement that adds up or lists the rows of every
// project of one organization, whatever project the caller is held to. The
// statement itself must filter to that organization's projects, and the caller
// must be allowed to learn what it returns. Only fn's queries see the other
// projects.
func (q *Queries) acrossOrganization(ctx context.Context, fn func(context.Context, *Queries) error) error {
	q = q.withDB(unbound(q.db))
	if q.joinsOpenTx(ctx) {
		return q.inPlatformScope(ctx, func() error { return fn(ctx, q) })
	}
	return fn(PlatformContext(ctx, PlatformOrganization), q)
}

// inPlatformScope runs fn with the transaction reaching every project, then
// restores the scope it had.
func (q *Queries) inPlatformScope(ctx context.Context, fn func() error) (err error) {
	var project, platform string
	if err := q.db.QueryRow(ctx, `SELECT COALESCE(current_setting('app.current_project_id', true), ''),
		COALESCE(current_setting('app.platform_scope', true), '')`).Scan(&project, &platform); err != nil {
		return fmt.Errorf("read transaction scope: %w", err)
	}
	if err := q.EnterPlatformScope(ctx); err != nil {
		return err
	}
	defer func() {
		if _, restoreErr := q.db.Exec(ctx, restoreScopeSQL, project, platform); restoreErr != nil {
			err = errors.Join(err, fmt.Errorf("restore transaction scope: %w", restoreErr))
		}
	}()
	return fn()
}
