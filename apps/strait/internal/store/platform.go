package store

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/config"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Row level security shows a session the rows of the project it names. A context
// says which scope its work runs in: one project, set on every statement and
// transaction it begins, or the platform pool, whose sessions reach every
// project. A context that says neither reaches no tenant row. A transaction that
// names a project is held to it on either pool.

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
	// PlatformWorkflow advances the steps of any project's workflow runs.
	PlatformWorkflow = PlatformReason{name: "workflow"}
	// PlatformRelay publishes the outbox of every project.
	PlatformRelay = PlatformReason{name: "relay"}
	// PlatformDelivery sends webhooks, notifications and log drains.
	PlatformDelivery = PlatformReason{name: "delivery"}
	// PlatformAudit is the Record writer, which appends the entries of many
	// projects in one batch.
	PlatformAudit = PlatformReason{name: "audit"}
	// PlatformWorkerStream serves the gRPC worker plane.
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

// contextScope is what a context asks for: one project, or the platform pool.
// Its zero value asks for neither.
type contextScope struct {
	project  string
	platform PlatformReason
}

func scopeFrom(ctx context.Context) contextScope {
	scope, _ := ctx.Value(scopeContextKey{}).(contextScope)
	return scope
}

// PlatformContext marks ctx as work that spans projects: statements that run
// outside a transaction, and transactions begun with it, go to the platform
// pool. A transaction already on ctx decides its own scope. The last scope put
// on a context wins.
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

// ScopedPool is the server's two database pools. A statement goes to the
// platform pool when its context says it spans projects, and otherwise to the
// application pool, under the project its context names.
type ScopedPool struct {
	app      *pgxpool.Pool
	platform *pgxpool.Pool
}

var (
	_ DBTX              = (*ScopedPool)(nil)
	_ TxBeginner        = (*ScopedPool)(nil)
	_ TxBeginnerOptions = (*ScopedPool)(nil)
	_ connAcquirer      = (*ScopedPool)(nil)
)

// NewScopedPool routes between the two pools. The caller closes them.
func NewScopedPool(app, platform *pgxpool.Pool) *ScopedPool {
	return &ScopedPool{app: app, platform: platform}
}

// route returns the pool for ctx, and the project to name on it, if any.
func (p *ScopedPool) route(ctx context.Context) (*pgxpool.Pool, string) {
	scope := scopeFrom(ctx)
	if scope.platform.name != "" {
		return p.platform, ""
	}
	return p.app, scope.project
}

// Exec implements DBTX.
func (p *ScopedPool) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	pool, project := p.route(ctx)
	if project == "" {
		return pool.Exec(ctx, sql, arguments...)
	}
	results, err := sendForProject(ctx, pool, project, []*pgx.QueuedQuery{{SQL: sql, Arguments: arguments}})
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
func (p *ScopedPool) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	pool, project := p.route(ctx)
	if project == "" {
		return pool.Query(ctx, sql, args...)
	}
	results, err := sendForProject(ctx, pool, project, []*pgx.QueuedQuery{{SQL: sql, Arguments: args}})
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
func (p *ScopedPool) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	pool, project := p.route(ctx)
	if project == "" {
		return pool.QueryRow(ctx, sql, args...)
	}
	results, err := sendForProject(ctx, pool, project, []*pgx.QueuedQuery{{SQL: sql, Arguments: args}})
	return projectRow{results: results, err: err}
}

// Begin implements TxBeginner.
func (p *ScopedPool) Begin(ctx context.Context) (pgx.Tx, error) {
	return p.BeginTx(ctx, pgx.TxOptions{})
}

// BeginTx implements TxBeginnerOptions. A project transaction names its project
// in the same round trip as BEGIN.
func (p *ScopedPool) BeginTx(ctx context.Context, opts pgx.TxOptions) (pgx.Tx, error) {
	pool, project := p.route(ctx)
	if project == "" {
		return pool.BeginTx(ctx, opts)
	}
	var batch pgx.Batch
	batch.BeginTx(opts)
	batch.Queue(setProjectSQL, project)
	results := pool.SendBatch(ctx, &batch)
	tx := results.Tx()
	if err := results.Close(); err != nil {
		return nil, errors.Join(fmt.Errorf("begin project transaction: %w", err), tx.Rollback(ctx))
	}
	return tx, nil
}

// SendBatch sends the batch on the pool ctx picks. A project batch runs in the
// one transaction the protocol gives it, which names the project first.
func (p *ScopedPool) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	pool, project := p.route(ctx)
	if project == "" {
		return pool.SendBatch(ctx, batch)
	}
	results, err := sendForProject(ctx, pool, project, batch.QueuedQueries)
	if err != nil {
		return failedBatch{err: err}
	}
	return results
}

// CopyFrom copies rows on the pool ctx picks.
func (p *ScopedPool) CopyFrom(ctx context.Context, table pgx.Identifier, columns []string, source pgx.CopyFromSource) (int64, error) {
	pool, project := p.route(ctx)
	if project == "" {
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

// Acquire takes a connection to hold a session lock on, from the application
// pool whatever ctx names. Its holder keeps it while the work under the lock
// takes platform connections, so a connection of the platform pool here would
// let enough holders take all of it and wait on each other. The connection has
// no scope and reaches no tenant row.
func (p *ScopedPool) Acquire(ctx context.Context) (*pgxpool.Conn, error) {
	return p.app.Acquire(ctx)
}

const setProjectSQL = "SELECT set_config('app.current_project_id', $1, true)"

// sendForProject sends queries behind a statement that names project, all in the
// one transaction a batch runs in, and returns the results of queries. A batch
// that queues its own BEGIN keeps the project, but its results hold no Tx.
func sendForProject(ctx context.Context, pool *pgxpool.Pool, project string, queries []*pgx.QueuedQuery) (pgx.BatchResults, error) {
	scoped := &pgx.Batch{QueuedQueries: make([]*pgx.QueuedQuery, 0, len(queries)+1)}
	scoped.Queue(setProjectSQL, project)
	scoped.QueuedQueries = append(scoped.QueuedQueries, queries...)
	results := pool.SendBatch(ctx, scoped)
	if _, err := results.Exec(); err != nil {
		return nil, errors.Join(err, results.Close())
	}
	return results, nil
}

// projectRow scans the one row of a project statement and ends its batch, which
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

// projectRows is the rows of a project statement. Closing them ends the batch.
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

// PoolShares divides DB_MAX_CONNS and DB_MIN_CONNS between the application and
// platform pools, so a process opens no more connections than it did with one.
// DB_PLATFORM_MAX_CONNS sets the platform share; without it the share follows
// the mode, since a worker's traffic is almost all platform work and an API
// node's almost all scoped. A worker's application pool still holds the sessions
// of the scheduler's advisory locks (ScopedPool.Acquire).
func PoolShares(cfg *config.Config) (app, platform PoolShare) {
	total := max(cfg.DBMaxConns, 2)
	size := cfg.DBPlatformMaxConns
	if size <= 0 {
		switch cfg.Mode {
		case "api":
			size = total / 5
		case "worker":
			size = total * 3 / 5
		default:
			size = total / 2
		}
	}
	size = min(max(size, 1), total-1)
	platform = PoolShare{Max: size, Min: cfg.DBMinConns * size / total}
	app = PoolShare{Max: total - size, Min: cfg.DBMinConns * (total - size) / total}
	return app, platform
}

// PoolShare is the size of one pool.
type PoolShare struct{ Max, Min int32 }

// NewPlatformPoolConfig builds the pool for work that spans projects. With
// DATABASE_PLATFORM_URL its role carries the platform setting. Without it the
// pool connects directly to PostgreSQL and asks for the setting as it connects,
// which a transaction-mode pooler would not carry to the server connection.
func NewPlatformPoolConfig(cfg *config.Config) (*pgxpool.Config, error) {
	platform := *cfg
	switch {
	case cfg.DatabasePlatformURL != "":
		platform.DatabaseURL = cfg.DatabasePlatformURL
	case cfg.DatabaseDirectURL != "":
		platform.DatabaseURL = cfg.DatabaseDirectURL
		platform.DBPgBouncerMode = false
	}
	poolConfig, err := NewPoolConfig(&platform)
	if err != nil {
		return nil, fmt.Errorf("platform pool: %w", err)
	}
	if cfg.DatabasePlatformURL == "" {
		poolConfig.ConnConfig.RuntimeParams[platformSetting] = "on"
	}
	return poolConfig, nil
}

// ErrPlatformScope means a pool does not have the scope the server relies on.
var ErrPlatformScope = errors.New("database pool has the wrong scope")

// CheckPlatformScope refuses to go on unless the platform pool reaches every
// project and the application pool does not. The first would stop all
// background work without an error; the second would undo tenant isolation.
func CheckPlatformScope(ctx context.Context, app, platform DBTX) error {
	reaches := func(db DBTX) (on bool, err error) {
		err = db.QueryRow(ctx, `SELECT rls_platform()`).Scan(&on)
		return on, err
	}
	on, err := reaches(platform)
	if err != nil {
		return fmt.Errorf("read platform pool scope: %w", err)
	}
	if !on {
		return fmt.Errorf("%w: platform sessions do not have %s on; behind a pooler set it on the role of DATABASE_PLATFORM_URL",
			ErrPlatformScope, platformSetting)
	}
	on, err = reaches(app)
	if err != nil {
		return fmt.Errorf("read application pool scope: %w", err)
	}
	if on {
		return fmt.Errorf("%w: application sessions have %s on; remove it from the role of DATABASE_URL",
			ErrPlatformScope, platformSetting)
	}
	return nil
}

// EnterPlatformScope lets the transaction q runs on reach every project, until
// it ends or names a project again.
func (q *Queries) EnterPlatformScope(ctx context.Context) error {
	_, err := q.db.Exec(ctx, `SELECT set_config('app.platform_scope', 'on', true),
		set_config('app.current_project_id', '', true)`)
	if err != nil {
		return fmt.Errorf("enter platform scope: %w", err)
	}
	return nil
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
		if _, restoreErr := q.db.Exec(ctx, `SELECT set_config('app.current_project_id', $1, true),
			set_config('app.platform_scope', $2, true)`, project, platform); restoreErr != nil {
			err = errors.Join(err, fmt.Errorf("restore transaction scope: %w", restoreErr))
		}
	}()
	return fn()
}
