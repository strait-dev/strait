package store

import "context"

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
