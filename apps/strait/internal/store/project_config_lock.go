package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

// The lock on the configuration of one project (specs/bundle-apply): its environments, job groups, jobs,
// pipelines and webhook subscriptions. What writes them as a whole, such as the apply of a bundle or the
// promote of a deployment, takes it alone. What writes one of them shares it, so single writes wait for an
// apply and not for each other. It is the first lock of its transaction: before a row, and before the locks
// of the limits, the environment tree and the pipeline graph.

const (
	lockProjectConfigSQL  = `SELECT pg_advisory_xact_lock(hashtextextended('project-config:' || $1::uuid::text, 0))`
	shareProjectConfigSQL = `SELECT pg_advisory_xact_lock_shared(hashtextextended('project-config:' || $1::uuid::text, 0))`
	// sharePipelineProjectConfigSQL shares the lock of the project that has a pipeline.
	sharePipelineProjectConfigSQL = `SELECT pg_advisory_xact_lock_shared(hashtextextended('project-config:' || project_id::text, 0)) FROM pipelines WHERE id = $1`
)

// errConfigLockShared refuses a transaction that shares the lock and then wants it alone: two of them
// would wait for each other.
var errConfigLockShared = errors.New("the transaction already shares the lock on the project configuration")

type configLockKey struct{ projectID string }

type configLockMode int

const (
	configLockShared configLockMode = iota + 1
	configLockAlone
)

// LockProjectConfig takes the lock alone, until the transaction that ctx carries ends. What the caller
// compares with the project has to be read in a later statement, because a statement that waits for a lock
// sees the project as it was before the wait.
func (q *Queries) LockProjectConfig(ctx context.Context, scope ProjectScope) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockProjectConfig")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("lock project configuration: %w", err)
	}
	if !q.inTx(ctx) {
		return errors.New("lock project configuration: needs an open transaction")
	}
	return q.lockProjectConfig(ctx, projectID)
}

func (q *Queries) lockProjectConfig(ctx context.Context, projectID string) error {
	switch q.heldConfigLock(ctx, projectID) {
	case configLockAlone:
		return nil
	case configLockShared:
		return fmt.Errorf("lock project configuration: %w", errConfigLockShared)
	}
	if _, err := q.db.Exec(ctx, lockProjectConfigSQL, projectID); err != nil {
		return fmt.Errorf("lock project configuration: %w", err)
	}
	q.rememberConfigLock(ctx, projectID, configLockAlone)
	return nil
}

// ShareProjectConfig shares the lock until the transaction that ctx carries ends. The store takes it in each
// write of the configuration; a caller takes it earlier when it takes another lock before such a write.
// Without a transaction there is nothing to hold it.
func (q *Queries) ShareProjectConfig(ctx context.Context, scope ProjectScope) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ShareProjectConfig")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("share project configuration: %w", err)
	}
	if !q.inTx(ctx) {
		return nil
	}
	return q.shareProjectConfig(ctx, projectID)
}

// shareProjectConfig costs an API request no round trip of its own: the statement goes out in front of the
// next one, and a transaction that has the lock does not ask again. A handle that cannot open a transaction
// would let go of the lock with the statement, so it takes none.
func (q *Queries) shareProjectConfig(ctx context.Context, projectID string) error {
	if !q.inTx(ctx) || q.heldConfigLock(ctx, projectID) != 0 {
		return nil
	}
	if err := Defer(ctx, q.db, Deferred{SQL: shareProjectConfigSQL, Args: []any{projectID}}); err != nil {
		return fmt.Errorf("share project configuration: %w", err)
	}
	q.rememberConfigLock(ctx, projectID, configLockShared)
	return nil
}

// sharePipelineConfig shares the lock of the project that has a pipeline, for a caller that names only the
// pipeline. One that is gone locks nothing.
func (q *Queries) sharePipelineConfig(ctx context.Context, pipelineID string) error {
	if !q.inTx(ctx) {
		return nil
	}
	if err := Defer(ctx, q.db, Deferred{SQL: sharePipelineProjectConfigSQL, Args: []any{pipelineID}}); err != nil {
		return fmt.Errorf("share project configuration: %w", err)
	}
	return nil
}

// changeConfig runs a write of the project's configuration behind the shared lock, in the open transaction
// or in one of its own.
func (q *Queries) changeConfig(ctx context.Context, projectID string, write func(ctx context.Context, q *Queries) error) error {
	locked := func(ctx context.Context, q *Queries) error {
		if err := q.shareProjectConfig(ctx, projectID); err != nil {
			return err
		}
		return write(ctx, q)
	}
	if q.inTx(ctx) {
		return locked(ctx, q)
	}
	return q.atomically(ctx, locked)
}

// lowerOrganization runs a write that lowers an organization to a limit, behind the shared lock of each of
// its live projects. The order keeps two such writes from waiting for each other.
func (q *Queries) lowerOrganization(ctx context.Context, orgID string, write func(ctx context.Context, q *Queries) error) error {
	return q.atomically(ctx, func(ctx context.Context, q *Queries) error {
		if err := q.shareOrganizationConfig(ctx, orgID); err != nil {
			return err
		}
		return write(ctx, q)
	})
}

func (q *Queries) shareOrganizationConfig(ctx context.Context, orgID string) error {
	if _, err := q.db.Exec(ctx, `
		WITH owned AS MATERIALIZED (
			SELECT id FROM projects WHERE org_id = org_id_of($1) AND deleted_at IS NULL ORDER BY id
		)
		SELECT pg_advisory_xact_lock_shared(hashtextextended('project-config:' || id::text, 0)) FROM owned`, orgID); err != nil {
		return fmt.Errorf("share configuration of the organization's projects: %w", err)
	}
	return nil
}

// inTx reports whether the statements of q run in an open transaction.
func (q *Queries) inTx(ctx context.Context) bool {
	switch unbound(q.db).(type) {
	case pgx.Tx:
		return true
	case *ctxAwareDBTX:
		_, ok := TxFromContext(ctx)
		return ok
	default:
		return false
	}
}

// runsInTxOf reports whether the statements of q run in the very transaction ctx carries. What q does in a
// savepoint ctx does not know of can roll back without ctx hearing of it, and the lock goes with it.
func (q *Queries) runsInTxOf(ctx context.Context) bool {
	tx, ok := TxFromContext(ctx)
	if !ok {
		return false
	}
	switch db := unbound(q.db).(type) {
	case *ctxAwareDBTX:
		return true
	case pgx.Tx:
		return db == unbound(tx)
	default:
		return false
	}
}

func (q *Queries) heldConfigLock(ctx context.Context, projectID string) configLockMode {
	if !q.runsInTxOf(ctx) {
		return 0
	}
	held, _ := RecallInTx(ctx, configLockKey{projectID})
	mode, _ := held.(configLockMode)
	return mode
}

func (q *Queries) rememberConfigLock(ctx context.Context, projectID string, mode configLockMode) {
	if q.runsInTxOf(ctx) {
		RememberInTx(ctx, configLockKey{projectID}, mode)
	}
}
