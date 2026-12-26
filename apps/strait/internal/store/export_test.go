package store

import (
	"context"
	"time"

	"strait/internal/domain"
)

// SetAuditEventPostInsertHookForTest installs a hook invoked after a Record
// entry is written and before its transaction commits. Returning an error rolls
// the transaction back. Test-only.
func SetAuditEventPostInsertHookForTest(q *Queries, fn func(ctx context.Context) error) {
	if q == nil {
		return
	}
	q.auditEventPostInsertHook = fn
}

// RoutedDBForTest is the handle q sends its statements through. Test-only.
func RoutedDBForTest(q *Queries) DBTX { return q.db }

// RefuseNestedLeaderLockQuietly makes a nested leader lock answer as it does in production
// for the rest of the test. Tests that use it must not run in parallel.
func RefuseNestedLeaderLockQuietly(t interface{ Cleanup(fn func()) }) {
	was := panicOnNestedLeaderLock
	panicOnNestedLeaderLock = func() bool { return false }
	t.Cleanup(func() { panicOnNestedLeaderLock = was })
}

// SetRecordHeadLockTimeoutForTest replaces the bound on the wait for a chain
// head and returns the one it replaced. Only for tests that do not run in
// parallel. Test-only.
func SetRecordHeadLockTimeoutForTest(bound string) (previous string) {
	previous, recordHeadLockTimeout = recordHeadLockTimeout, bound
	return previous
}

// SetReleaseBatchSizeForTest makes each transaction of a release of held workflow runs move at most size runs
// for the rest of the test. Tests that use it must not run in parallel.
func SetReleaseBatchSizeForTest(t interface{ Cleanup(fn func()) }, size int) {
	was := releaseBatchSize
	releaseBatchSize = size
	t.Cleanup(func() { releaseBatchSize = was })
}

// WorkflowHeldRunsSQLForTest is the statement that finds the held runs of a version, for a test of its plan.
const WorkflowHeldRunsSQLForTest = workflowHeldRunsSQL

// DeleteRunSideRowsForTest deletes the rows that hang off runs, as the purge of a project does before it deletes
// the runs. Test-only.
func DeleteRunSideRowsForTest(ctx context.Context, q *Queries, ids []string) error {
	return q.deleteRunSideRows(ctx, ids)
}

// SendPrefixEventsLimitedForTest is SendPrefixEvents with its own bound on the keys of one send, so
// that a test pages through a few keys. Test-only.
func SendPrefixEventsLimitedForTest(ctx context.Context, q *Queries, scope ProjectScope, prefix, after string, event *domain.KeyEvent, limit int) (PrefixSend, error) {
	return q.sendPrefixEvents(ctx, scope, prefix, after, event, limit)
}

// PruneDefaultOutboxForTest clears the default partition of the outbox with its own bound on one delete. Test-only.
func PruneDefaultOutboxForTest(ctx context.Context, q *Queries, doneBefore, failedBefore time.Time, batch int) error {
	return q.pruneDefaultOutbox(ctx, doneBefore, failedBefore, batch)
}
