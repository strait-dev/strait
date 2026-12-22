package store

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// How a statement that writes one of the claimed tables takes its row locks.
// Claims lock the rows they lease in id order and keep the lock of a row that
// changed under them until their statement ends (specs/rowclaim), so a
// statement that writes several rows of these tables must lock them in id
// order too, or two statements can each wait for a row the other holds.
const (
	// One row, named by its key.
	lockSingle = "single"
	// Several rows, locked in id order by a lateral primary key lookup before
	// the write.
	lockOrdered = "ordered"
	// Several rows, taken in id order by an INSERT ... ORDER BY ... ON CONFLICT.
	lockOrderedInsert = "ordered-insert"
	// Several rows, deleted or updated by a key list the same function locked
	// in id order first.
	lockEarlier = "locked-earlier"
	// New rows only: nothing existing is locked.
	lockInsert = "insert"
)

type writerKey struct{ fn, table string }

// claimedTableWriters names every function that writes a claimed table. A
// function that is not listed fails the test, so a new writer states how it
// orders its locks.
var claimedTableWriters = map[writerKey]string{
	{"UpdateWebhookDelivery", "webhook_deliveries"}:           lockSingle,
	{"RetryWebhookDeliveryScoped", "webhook_deliveries"}:      lockSingle,
	{"ClaimDueWebhookDeliveries", "webhook_deliveries"}:       lockOrdered,
	{"UpdateClaimedWebhookDeliveries", "webhook_deliveries"}:  lockOrdered,
	{"DeleteOldWebhookDeliveries", "webhook_deliveries"}:      lockOrdered,
	{"ResetStuckWebhookDeliveries", "webhook_deliveries"}:     lockOrdered,
	{"deleteWebhookSubscriptionLocked", "webhook_deliveries"}: lockOrdered,
	{"moveWebhookDeliveries", "webhook_deliveries"}:           lockOrdered,
	{"releaseWaitingWebhooksOnce", "webhook_deliveries"}:      lockOrdered,
	{"QueueApprovalNotices", "notification_deliveries"}:       lockInsert,
	{"ReplayWebhookDeliveryScoped", "webhook_deliveries"}:     lockInsert,
	{"runJobWebhookEffect", "webhook_deliveries"}:             lockInsert,
	{"CreateOutboxWebhookDeliveries", "webhook_deliveries"}:   lockInsert,
	{"CreateWebhookDelivery", "webhook_deliveries"}:           lockInsert,

	{"ClaimPendingNotificationDeliveries", "notification_deliveries"}: lockOrdered,
	{"UpdateClaimedNotificationDelivery", "notification_deliveries"}:  lockSingle,
	{"SweepNotificationDeliveries", "notification_deliveries"}:        lockOrdered,
	{"CreateOutboxNotificationDeliveries", "notification_deliveries"}: lockInsert,
	{"CreateNotificationDelivery", "notification_deliveries"}:         lockInsert,
	{"CreateNotificationDeliveries", "notification_deliveries"}:       lockInsert,

	{"CreateOutboxLogDrainRuns", "log_drain_cursors"}: lockOrderedInsert,
	{"ClaimLogDrains", "log_drain_cursors"}:           lockOrdered,
	{"PinLogDrainBatch", "log_drain_cursors"}:         lockSingle,
	{"AdvanceLogDrain", "log_drain_cursors"}:          lockSingle,
	{"DeferLogDrain", "log_drain_cursors"}:            lockSingle,
	{"DropOverdueLogDrainRuns", "log_drain_cursors"}:  lockSingle,
	{"StopLogDrain", "log_drain_cursors"}:             lockSingle,
	{"applyLogDrainPatch", "log_drain_cursors"}:       lockSingle,
	{"SweepLogDrainFeed", "log_drain_cursors"}:        lockOrdered,

	{"AcknowledgeWorkerTasks", "worker_tasks"}:                    lockOrdered,
	{"requeueLostWorkerRunsSQL", "worker_tasks"}:                  lockOrdered,
	{"runTaskClose", "worker_tasks"}:                              lockOrdered,
	{"ClaimRecoverableWorkerTaskResults", "worker_tasks"}:         lockOrdered,
	{"CreateWorkerTask", "worker_tasks"}:                          lockInsert,
	{"CreateWorkerTasks", "worker_tasks"}:                         lockInsert,
	{"WithdrawWorkerTask", "worker_tasks"}:                        lockSingle,
	{"WithdrawUnsentTask", "worker_tasks"}:                        lockSingle,
	{"CloseLostWorkerTask", "worker_tasks"}:                       lockSingle,
	{"CancelWorkerTask", "worker_tasks"}:                          lockSingle,
	{"CloseUnansweredWorkerTask", "worker_tasks"}:                 lockSingle,
	{"ClaimGatewayTasks", "worker_tasks"}:                         lockOrdered,
	{"DeclineGatewayTasks", "worker_tasks"}:                       lockOrdered,
	{"DeclineUnclaimedGatewayTasks", "worker_tasks"}:              lockOrdered,
	{"FinishGatewayCancels", "worker_tasks"}:                      lockOrdered,
	{"UpdateWorkerTaskStatus", "worker_tasks"}:                    lockSingle,
	{"RecordWorkerAnswer", "worker_tasks"}:                        lockSingle,
	{"RecordWorkerAnswers", "worker_tasks"}:                       lockOrdered,
	{"RecordLateWorkerAnswer", "worker_tasks"}:                    lockSingle,
	{"EndWorkerStream", "worker_tasks"}:                           lockOrdered,
	{"TakeOverWorkerTasks", "worker_tasks"}:                       lockOrdered,
	{"ResetWorkerTaskFinalizingToResultReceived", "worker_tasks"}: lockSingle,
	{"MarkOpenWorkerTaskResultReceivedByRunID", "worker_tasks"}:   lockSingle,

	{"CreateAuditEventDeadletter", "audit_events_deadletter"}:                lockInsert,
	{"replayAuditEventDeadletterTx", "audit_events_deadletter"}:              lockSingle,
	{"DeleteAuditEventDeadletter", "audit_events_deadletter"}:                lockSingle,
	{"dropAuditEventDeadletterWithAuditTx", "audit_events_deadletter"}:       lockSingle,
	{"IncrementAuditDeadletterAttempt", "audit_events_deadletter"}:           lockSingle,
	{"MarkAuditDeadletterReclaimed", "audit_events_deadletter"}:              lockSingle,
	{"DeleteAuditDeadletterOlderThan", "audit_events_deadletter"}:            lockOrdered,
	{"deleteAuditDeadletterOlderThanWithAuditTx", "audit_events_deadletter"}: lockEarlier,
}

// writesClaimedTable matches the head of a statement that writes one of the
// claimed tables. A statement built from a table name at run time, such as the
// project purge, is not seen here.
var writesClaimedTable = regexp.MustCompile(
	`(?i)\b(UPDATE|DELETE\s+FROM|INSERT\s+INTO)\s+(webhook_deliveries|notification_deliveries|log_drain_cursors|worker_tasks|audit_events_deadletter)\b`)

type statement struct {
	fn, table, sql string
}

// claimedTableStatements returns every string literal in the non-test files of
// the package that writes a claimed table, with the function it sits in.
func claimedTableStatements(t *testing.T) (all []statement, byFunc map[string][]string) {
	t.Helper()
	fset := token.NewFileSet()
	entries, err := os.ReadDir(".")
	require.NoError(t, err)

	byFunc = map[string][]string{}
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, name, nil, 0)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				lit, ok := n.(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					return true
				}
				sql, err := strconv.Unquote(lit.Value)
				if err != nil {
					return true
				}
				byFunc[fd.Name.Name] = append(byFunc[fd.Name.Name], sql)
				for _, m := range writesClaimedTable.FindAllStringSubmatch(sql, -1) {
					all = append(all, statement{fn: fd.Name.Name, table: strings.ToLower(m[2]), sql: sql})
				}
				return true
			})
		}
	}
	return all, byFunc
}

var multiRow = regexp.MustCompile(`(?i)unnest\(|=\s*ANY\s*\(|\bIN\s*\(\s*SELECT`)

// insertsInKeyOrder reports an INSERT that takes its rows in key order and
// resolves a conflict on a row it reaches in that order.
func insertsInKeyOrder(sql string) bool {
	order := strings.Index(sql, "ORDER BY")
	return order >= 0 && strings.Index(sql, "ON CONFLICT") > order
}

func locksInIDOrder(sql string) bool {
	order := strings.Index(sql, "ORDER BY")
	lock := strings.Index(sql, "FOR UPDATE OF")
	return order >= 0 && lock > order && strings.Contains(sql, "CROSS JOIN LATERAL")
}

func TestClaimedTableWritersLockInIDOrder(t *testing.T) {
	t.Parallel()

	all, byFunc := claimedTableStatements(t)
	require.NotEmpty(t, all)

	seen := map[writerKey]bool{}
	for _, st := range all {
		key := writerKey{st.fn, st.table}
		seen[key] = true
		kind, listed := claimedTableWriters[key]
		if !assert.True(t, listed, "%s writes %s and is not in claimedTableWriters: say how it orders its row locks", st.fn, st.table) {
			continue
		}
		name := st.fn + "/" + st.table

		switch kind {
		case lockSingle:
			if multiRow.MatchString(st.sql) {
				assert.Contains(t, st.sql, "LIMIT 1", "%s is listed as a one-row write but names several rows", name)
			}
		case lockOrdered:
			assert.True(t, locksInIDOrder(st.sql) || insertsInKeyOrder(st.sql), "%s writes several rows and must lock them in id order (ORDER BY, then a lateral FOR UPDATE OF) before it writes:\n%s", name, st.sql)
		case lockOrderedInsert:
			assert.True(t, insertsInKeyOrder(st.sql),
				"%s upserts several rows and must insert them in key order:\n%s", name, st.sql)
		case lockEarlier:
			assert.True(t, slices.ContainsFunc(byFunc[st.fn], locksInIDOrder),
				"%s writes rows by a key list and must lock them in id order earlier in the function", name)
		case lockInsert:
			assert.NotContains(t, strings.ToUpper(st.sql), "DO UPDATE", "%s is listed as an insert of new rows but upserts", name)
			assert.Regexp(t, `(?i)INSERT\s+INTO`, st.sql, "%s", name)
		}
	}

	var stale []string
	for key := range claimedTableWriters {
		if !seen[key] {
			stale = append(stale, key.fn+"/"+key.table)
		}
	}
	sort.Strings(stale)
	assert.Empty(t, stale, "listed writers that no longer write their table: remove them or fix their name")
}

// claimedPurgeTables are the tables of writesClaimedTable that the project purge
// deletes from, and the key each is locked by.
var claimedPurgeTables = map[string][]string{
	"webhook_deliveries":      {"id"},
	"notification_deliveries": {"id"},
	"log_drain_cursors":       {"project_id", "drain_id"},
	"worker_tasks":            {"id"},
}

// The purge builds its statements from a table name, which the scan of string
// literals above cannot see. A step that purges a claimed table must say so with
// purgeOrdered, whose statement locks in key order.
func TestProjectPurgeLocksClaimedTablesInKeyOrder(t *testing.T) {
	t.Parallel()

	file, err := parser.ParseFile(token.NewFileSet(), "project_purge.go", nil, 0)
	require.NoError(t, err)

	steps := map[string]string{}
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || len(call.Args) == 0 {
			return true
		}
		fn, ok := call.Fun.(*ast.Ident)
		if !ok || !strings.HasPrefix(fn.Name, "purge") {
			return true
		}
		lit, ok := call.Args[0].(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return true
		}
		table, err := strconv.Unquote(lit.Value)
		require.NoError(t, err)
		steps[table] = fn.Name
		return true
	})

	for table, key := range claimedPurgeTables {
		assert.Equal(t, "purgeOrdered", steps[table],
			"the purge deletes %s, which claims lease rows of, and must lock them in key order", table)
		query := purgeOrderedQuery(table, key...)
		assert.True(t, locksInIDOrder(query), "the purge statement for %s does not lock in key order:\n%s", table, query)
		for _, k := range key {
			assert.Contains(t, query, "t."+k+" = p."+k, "%s is part of the key the purge locks %s by", k, table)
		}
	}
}
