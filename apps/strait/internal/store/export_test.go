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
func RefuseNestedLeaderLockQuietly(t interface{ Cleanup(func()) }) {
	was := panicOnNestedLeaderLock
	panicOnNestedLeaderLock = func() bool { return false }
	t.Cleanup(func() { panicOnNestedLeaderLock = was })
}
