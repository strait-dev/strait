package events

import (
	"context"
	"time"

	"strait/internal/clickhouse"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
)

// Store is the database the relay works on.
type Store interface {
	// InTx runs fn in a transaction, or in a savepoint when the Store is already
	// inside one.
	InTx(ctx context.Context, fn func(tx Store) error) error
	// KeepWrites is the same transaction, whose writes may wait for the next statement
	// that has an answer and go out with it in one round trip. The error of one that
	// waited comes from that statement.
	KeepWrites() Store
	// FlushKept sends the writes that wait.
	FlushKept(ctx context.Context) error
	// EnterPlatformScope lets the transaction see every project's rows.
	EnterPlatformScope(ctx context.Context) error

	AcquireOutboxFence(ctx context.Context, system store.SystemScope) (int64, error)
	HoldOutboxFence(ctx context.Context, system store.SystemScope, fence int64) error
	ListPendingOutboxEvents(ctx context.Context, system store.SystemScope, limit int) ([]store.OutboxEvent, error)
	MarkOutboxEvents(ctx context.Context, system store.SystemScope, outcomes []store.OutboxOutcome, exportDone bool) error
	// LimitSinkWrites shortens the time limits of the statements that follow in the
	// transaction.
	LimitSinkWrites(ctx context.Context) error
	NoteOwedSinks(ctx context.Context, system store.SystemScope, owed []store.OwedSinkEvent, now time.Time) error
	ListOwedSinkEvents(ctx context.Context, system store.SystemScope, sink string, now time.Time, limit int) ([]store.OwedSinkEvent, error)
	SettleOwedSinkEvents(ctx context.Context, system store.SystemScope, sink string, done []string, failed []store.OwedSinkEvent, now time.Time) error
	OldestOwedSinkEvents(ctx context.Context, system store.SystemScope, sinks []string) (map[string]time.Time, error)
	ListUnexportedOutboxEvents(ctx context.Context, system store.SystemScope, maxVersion, limit int) ([]store.OutboxEvent, error)
	ReadExportBatch(ctx context.Context, system store.SystemScope) (store.ExportBatch, error)
	OpenExportBatch(ctx context.Context, system store.SystemScope, batch store.ExportBatch) (store.ExportBatch, error)
	SplitExportBatch(ctx context.Context, system store.SystemScope, batchID, table string) error
	CloseExportBatch(ctx context.Context, system store.SystemScope, batchID string, left []string) error
	ListExportBatchEvents(ctx context.Context, system store.SystemScope, ids []string) ([]store.OutboxEvent, error)
	ListExportBatchRunEvents(ctx context.Context, system store.SystemScope, ids []string) ([]store.OutboxRunEvent, error)
	MarkOutboxExported(ctx context.Context, system store.SystemScope, ids []string) error
	RecordDeadExport(ctx context.Context, scope store.ProjectScope, e store.OutboxEvent, reason string) error
	ReadOutboxBacklog(ctx context.Context, system store.SystemScope) (store.OutboxBacklog, error)
	EnsureOutboxPartitions(ctx context.Context, system store.SystemScope, from time.Time, days int) error
	PruneOutbox(ctx context.Context, system store.SystemScope, doneBefore, failedBefore time.Time) (int, error)

	ListOutboxSinkTargets(ctx context.Context, system store.SystemScope, projectIDs []string) (store.OutboxSinkTargets, error)
	ListOutboxRunDetails(ctx context.Context, system store.SystemScope, runIDs, withResult []string, withCosts bool) (map[string]store.OutboxRunDetail, error)
	// ListRunFacts and ListSubscriptionFilters are the reads of RunFactQueries.
	RunFactQueries
	ListOutboxRunEvents(ctx context.Context, system store.SystemScope, runIDs []string, after store.OutboxRunEvent, limit int) ([]store.OutboxRunEvent, error)
	ListOutboxStepRuns(ctx context.Context, system store.SystemScope, stepRunIDs []string) (map[string]store.OutboxStepRun, error)
	ListOutboxStepStages(ctx context.Context, system store.SystemScope, stepRunIDs []string) (map[string]store.OutboxStepStage, error)
	ListOutboxEventWaits(ctx context.Context, system store.SystemScope, triggerIDs []string) (map[string]store.OutboxEventWait, error)
	CreateOutboxWebhookDeliveries(ctx context.Context, system store.SystemScope, deliveries []store.OutboxWebhookDelivery) error
	CreateOutboxNotificationDeliveries(ctx context.Context, system store.SystemScope, deliveries []domain.NotificationDelivery) error
	FoldJobRunStats(ctx context.Context, system store.SystemScope, samples []store.JobRunSample) error
	CreateOutboxLogDrainRuns(ctx context.Context, system store.SystemScope, runs []store.OutboxLogDrainRun) error
	// AppendAuditEventsUnannounced appends the entries and fills them in without
	// writing a record.appended event. The relay forwards them to the drain itself.
	AppendAuditEventsUnannounced(ctx context.Context, events ...*domain.AuditEvent) error
	ListRecordRanges(ctx context.Context, system store.SystemScope, ranges []store.RecordRange) ([]domain.AuditEvent, error)
}

// NewStore adapts the store queries. They must carry the audit signing key: the
// relay writes run audit entries.
func NewStore(q *store.Queries) Store { return queriesStore{Queries: q} }

type queriesStore struct {
	*store.Queries

	inTx bool
}

var _ Store = queriesStore{}

func (s queriesStore) InTx(ctx context.Context, fn func(Store) error) error {
	return s.WithDeferringTx(ctx, func(tx *store.Queries) error {
		// A savepoint is there before the statements it is for are sent. The driver
		// prepares every new statement of a round trip before it runs the first, and one
		// that cannot be prepared, as on a locked table, would leave none to go back to.
		if s.inTx {
			if err := tx.FlushKept(ctx); err != nil {
				return err
			}
		}
		return fn(queriesStore{Queries: tx, inTx: true})
	})
}

func (s queriesStore) KeepWrites() Store {
	return queriesStore{Queries: s.Queries.KeepWrites(), inTx: s.inTx}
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

// CacheInvalidator drops cached values on every replica. It publishes them
// together and in their order: the relay's transaction is open meanwhile.
type CacheInvalidator interface {
	PublishInvalidations(ctx context.Context, stale []domain.CacheInvalidation) error
}

// BarrierWriter writes the barrier that makes the shared cache refuse the entry
// an event made stale. It returns nil for a namespace it holds nothing for, and
// an error only when the barrier is not in place: the relay then keeps the event
// and writes it again, because a node that reads the old entry keeps serving it.
type BarrierWriter interface {
	WriteBarrier(ctx context.Context, namespace, key string, version int64) error
}

// ProjectClearer removes a project's permissions from the shared cache and keeps
// older ones from being stored again. Like a barrier, an error means that it is
// not done, and the relay does it again.
type ProjectClearer interface {
	ClearProject(ctx context.Context, projectID string) error
}

// SLOWaker asks for an early evaluation of a job's objectives. It must not block.
type SLOWaker interface {
	Wake(jobID string)
}

// Analytics stores the analytics rows of finished runs, pipeline runs and steps,
// of new event waits, and of approvals.
type Analytics interface {
	// Insert writes the records of one table now. The same batch sent again lands
	// once. clickhouse.ErrRefused means that the rows are at fault and none of them
	// is in; any other error says nothing about where they are.
	Insert(ctx context.Context, batch clickhouse.Batch, records []any) error
}
