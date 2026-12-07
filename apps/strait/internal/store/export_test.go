package store

import "context"

var HistoryArchiveColumnsForTest = historyArchiveColumns

// SetAuditEventPostInsertHookForTest installs a hook invoked after a Record
// entry is written and before its transaction commits. Returning an error rolls
// the transaction back. Test-only.
func SetAuditEventPostInsertHookForTest(q *Queries, fn func(ctx context.Context) error) {
	if q == nil {
		return
	}
	q.auditEventPostInsertHook = fn
}
