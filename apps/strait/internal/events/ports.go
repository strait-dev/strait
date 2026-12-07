package events

import (
	"context"
	"time"

	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
)

// Store is the database the relay works on.
type Store interface {
	// InTx runs fn in a transaction, or in a savepoint when the Store is already
	// inside one.
	InTx(ctx context.Context, fn func(tx Store) error) error
	// ClearProjectContext lets the transaction see every project's rows.
	ClearProjectContext(ctx context.Context) error

	AcquireOutboxFence(ctx context.Context, system store.SystemScope) (int64, error)
	HoldOutboxFence(ctx context.Context, system store.SystemScope, fence int64) (bool, error)
	ListPendingOutboxEvents(ctx context.Context, system store.SystemScope, limit int) ([]store.OutboxEvent, error)
	MarkOutboxEvents(ctx context.Context, system store.SystemScope, outcomes []store.OutboxOutcome, exportDone bool) error
	ListUnexportedOutboxEvents(ctx context.Context, system store.SystemScope, limit int) ([]store.OutboxEvent, error)
	MarkOutboxExported(ctx context.Context, system store.SystemScope, ids []string) error
	RecordDeadExport(ctx context.Context, scope store.ProjectScope, e store.OutboxEvent, reason string) error
	ReadOutboxBacklog(ctx context.Context, system store.SystemScope) (store.OutboxBacklog, error)
	EnsureOutboxPartitions(ctx context.Context, system store.SystemScope, from time.Time, days int) error
	PruneOutbox(ctx context.Context, system store.SystemScope, doneBefore, failedBefore time.Time) (int, error)

	ListOutboxSinkTargets(ctx context.Context, system store.SystemScope, projectIDs []string) (store.OutboxSinkTargets, error)
	ListOutboxRunDetails(ctx context.Context, system store.SystemScope, runIDs, withResult []string, withCosts bool) (map[string]store.OutboxRunDetail, error)
	ListOutboxRunEvents(ctx context.Context, system store.SystemScope, runIDs []string, after store.OutboxRunEvent, limit int) ([]store.OutboxRunEvent, error)
	ListOutboxStepErrors(ctx context.Context, system store.SystemScope, stepRunIDs []string) (map[string]store.OutboxStepError, error)
	ListOutboxEventWaits(ctx context.Context, system store.SystemScope, triggerIDs []string) (map[string]store.OutboxEventWait, error)
	CreateOutboxWebhookDeliveries(ctx context.Context, system store.SystemScope, deliveries []store.OutboxWebhookDelivery) error
	CreateOutboxNotificationDeliveries(ctx context.Context, system store.SystemScope, deliveries []domain.NotificationDelivery) error
	FoldJobRunStats(ctx context.Context, system store.SystemScope, samples []store.JobRunSample) error
	CreateOutboxLogDrainRuns(ctx context.Context, system store.SystemScope, runs []store.OutboxLogDrainRun) error
	AppendAuditEvents(ctx context.Context, events ...*domain.AuditEvent) error
	ListRecordRanges(ctx context.Context, system store.SystemScope, ranges []store.RecordRange) ([]domain.AuditEvent, error)
}

// NewStore adapts the store queries. They must carry the audit signing key: the
// relay writes run audit entries.
func NewStore(q *store.Queries) Store {
	return queriesStore{Queries: q}
}

type queriesStore struct {
	*store.Queries
}

var _ Store = queriesStore{}

func (s queriesStore) InTx(ctx context.Context, fn func(Store) error) error {
	return s.WithTxQueries(ctx, func(tx *store.Queries) error {
		return fn(queriesStore{Queries: tx})
	})
}

// Listener is the relay's own database session: the leader lock and the wake-up
// notifications. The database ends a session that stays quiet, which releases the
// lock of a relay that stopped running.
type Listener interface {
	TryLead(ctx context.Context) (bool, error)
	Listen(ctx context.Context) error
	// TakeFence raises the relay fence through the session that holds the lock,
	// so a leader whose session is gone cannot raise it.
	TakeFence(ctx context.Context, system store.SystemScope) (int64, error)
	Wait(ctx context.Context, timeout time.Duration) error
	// Keepalive keeps the session while the leader is too busy to Wait. An error
	// means the session, and the lock, are gone.
	Keepalive(ctx context.Context) error
	Close(ctx context.Context) error
}

var _ Listener = (*store.OutboxListener)(nil)

// Realtime carries live updates to connected clients.
type Realtime interface {
	PublishBatch(ctx context.Context, messages []pubsub.PubSubMessage) error
}

// CacheInvalidator drops a cached value on every replica.
type CacheInvalidator interface {
	PublishInvalidate(ctx context.Context, namespace, key string, version int64) error
}

// SLOWaker asks for an early evaluation of a job's objectives. It must not block.
type SLOWaker interface {
	Wake(jobID string)
}

// Analytics stores the analytics rows of finished runs, workflow runs and steps,
// of new event waits, and of approvals.
type Analytics interface {
	// Insert writes the records now and reports whether they were accepted.
	Insert(ctx context.Context, records []any) error
	Healthy(ctx context.Context) bool
}
