package store

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	writeSQL = regexp.MustCompile(`(?i)\b(INSERT\s+INTO|UPDATE\s+[a-z_]+(\s+(AS\s+)?[a-z]+)?\s+SET|DELETE\s+FROM|FOR\s+(NO\s+KEY\s+)?UPDATE)\b`)
	// readName is how a method that only reads is named.
	readName = regexp.MustCompile(`^([Gg]et|[Ll]ist|Lookup|Read|[Cc]ount|[Ss]um|Is|Has|Open|UsageCommitted|runsInScope|requireRunsInScope|requireRunHeld|refusedRunTokenWrite|EnsureRunActiveForAttempt|environmentChain|RunJobID|TriggerKeyRunID|ApprovedCostBudgets|CostBudgetsForJob|Stream(Jobs|Workflows|Runs|AuditEvents)|[Vv]erify(AuditChain|RecordChain)|DLQDepth|has(ProjectAdmin)|UserHasProjectAccess|requireOrgMember|requireWritableProject|requireCurrentProjectContext|checkEnvironmentParent|checkSecretJob|ensureParentRoleInProject|refused(DeliveryRetry|JobUpdate)|secretEnvironmentID|signingKeyForHead|openAuditSigningKey|open(Value|EnvironmentValues)|seal(Value|Variables)|hiddenValueHasher|chainVariables|CronFireKept|CronWorkflowRunExists|acquireWebhookProjectLimitLock)`)
	// bindsItself sets its scope in a transaction of its own: both purges remove
	// the rows of a project that no longer reads as live.
	bindsItself = []string{"forWrite", "PurgeProjectBatch", "PurgeRecordBatch"}
	// takesProjectUnbound names the methods that take a project id and write
	// without binding it, and why that is safe. Each reason is a claim a reviewer
	// can check against the method.
	takesProjectUnbound = map[string]string{
		"CreateDeviceCode":            "cli_device_codes has no project policy: a device code exists before a project does, and its project id is an input to approval, not the tenant of the row",
		"ApproveDeviceCode":           "cli_device_codes has no project policy; the project id is the value the approval writes into the row",
		"ApproveDeviceCodeByUserCode": "cli_device_codes has no project policy; the project id is the value the approval writes into the row",
		"cancelChildRuns":             "the one body of CancelChildRunsByParentIDs, which runs for the engine under the platform scope with no project, and of the scoped form, which binds through forWrite before the call; the project id only filters",
		"cancelNonTerminalStepRuns":   "the one body of CancelNonTerminalStepRuns, which runs for the engine under the platform scope with no project, and of the scoped form, which binds through forWrite before the call; the project id only filters",
		"cancelJobRunsByWorkflowRun":  "the one body of CancelJobRunsByWorkflowRun, which runs for the engine under the platform scope with no project, and of the scoped form, which binds through forWrite before the call; the project id only filters",
		"updateWorkflowRunStatus":     "the one body of UpdateWorkflowRunStatus, which runs for the engine under the platform scope with no project, and of the scoped form, which binds through forWrite before the call; the project id only filters",
		"updateStepRunStatus":         "the one body of UpdateStepRunStatus, which runs for the engine under the platform scope with no project, and of the scoped form, which binds through forWrite before the call; the project id only filters",
		"sweepRunIDs":                 "the sweeps run across projects under the platform scope; the project id filters the runs it locks and names no tenant to write as",
		"TryAcquireCronFire":          "joins the transaction bound to the context so the claim commits with the fire it stands for; bindCronFireScope holds the project to that scope",
		"KeepCronFire":                "joins the transaction bound to the context so the claim commits with the fire it stands for; bindCronFireScope holds the project to that scope",
		"createRunCheckpointLocked":   "runs in the transaction of CreateRunCheckpoint, which carries no project when the run token already fixed the run, and of the attempt variant, which binds",
		"SetProjectContext":           "is the primitive that names a project for the rest of a transaction, for callers that begin one themselves",
		"boundTo":                     "is the binding",
	}
	// boundByCaller are the helpers that write or lock on the transaction or the
	// bound queries of their caller. TestScopedWritesBind requires every caller to
	// bind first.
	boundByCaller = []string{
		"deleteJobTx", "deleteWebhookSubscriptionLocked", "tryAcquireWithAdvisoryLock",
		"dropAuditEventDeadletterWithAuditTx", "replayAuditEventDeadletterTx",
	}
)

// TestScopedWritesBind keeps a write that takes a scope from reaching the
// database without that project bound for row level security.
func TestScopedWritesBind(t *testing.T) {
	t.Parallel()

	type method struct {
		binds, writes bool
		passesScopeTo []string
	}
	methods := map[string]method{}
	// calls holds the names each method of any receiver calls through a selector.
	calls := map[string][]string{}
	entries, err := os.ReadDir(".")
	require.NoError(t, err)
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv == nil || fn.Body == nil {
				continue
			}
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				if call, ok := node.(*ast.CallExpr); ok {
					if selector, ok := call.Fun.(*ast.SelectorExpr); ok {
						calls[fn.Name.Name] = append(calls[fn.Name.Name], selector.Sel.Name)
					}
				}
				return true
			})
			// The scope is a value of the scope types, or the plain id of a
			// project: a string called projectID names the tenant of the write as
			// surely as a scope does, and is as easy to leave unbound.
			scope := ""
			for _, param := range fn.Type.Params.List {
				ident, ok := param.Type.(*ast.Ident)
				if !ok {
					continue
				}
				for _, name := range param.Names {
					if ident.Name == "ProjectScope" || ident.Name == "TenantScope" || ident.Name == "Scope" ||
						ident.Name == "string" && name.Name == "projectID" {
						scope = name.Name
					}
				}
			}
			if receiver, ok := fn.Recv.List[0].Type.(*ast.StarExpr); !ok || scope == "" ||
				receiver.X.(*ast.Ident).Name != "Queries" {
				continue
			}
			var m method
			ast.Inspect(fn.Body, func(node ast.Node) bool {
				switch n := node.(type) {
				case *ast.BasicLit:
					m.writes = m.writes || n.Kind == token.STRING && writeSQL.MatchString(n.Value)
				case *ast.CallExpr:
					selector, ok := n.Fun.(*ast.SelectorExpr)
					if !ok {
						return true
					}
					m.binds = m.binds || selector.Sel.Name == "forWrite" || selector.Sel.Name == "boundTo" && boundToScope(n, scope)
					if slices.ContainsFunc(n.Args, func(arg ast.Expr) bool {
						ident, ok := arg.(*ast.Ident)
						return ok && ident.Name == scope
					}) {
						m.passesScopeTo = append(m.passesScopeTo, selector.Sel.Name)
					}
				}
				return true
			})
			methods[fn.Name.Name] = m
		}
	}
	require.Greater(t, len(methods), 80)

	var bound func(name string, seen map[string]bool) bool
	bound = func(name string, seen map[string]bool) bool {
		m, ok := methods[name]
		if !ok || seen[name] {
			return false
		}
		seen[name] = true
		return m.binds || slices.ContainsFunc(m.passesScopeTo, func(next string) bool { return bound(next, seen) })
	}

	for name := range takesProjectUnbound {
		assert.Contains(t, methods, name, "%s is listed as writing unbound but takes no project: remove it", name)
	}
	for _, name := range boundByCaller {
		assert.Contains(t, methods, name, "%s is listed as bound by its caller but takes no project: remove it", name)
	}

	// bindsBefore says whether a method binds the project of its own work before
	// it calls anything else.
	bindsBefore := func(name string) bool {
		return slices.Contains(bindsItself, name) || slices.Contains(boundByCaller, name) || bound(name, map[string]bool{})
	}

	for name, m := range methods {
		t.Run("DB-025 "+name, func(t *testing.T) {
			t.Parallel()
			switch {
			case slices.Contains(bindsItself, name):
			case takesProjectUnbound[name] != "":
			case slices.Contains(boundByCaller, name):
				var callers []string
				for caller, called := range calls {
					if slices.Contains(called, name) {
						callers = append(callers, caller)
					}
				}
				assert.NotEmpty(t, callers, "%s is listed as bound by its caller but nothing calls it", name)
				for _, caller := range callers {
					assert.True(t, bindsBefore(caller) || scopeBinds(calls[caller]), "%s runs on the binding of %s, which does not bind", name, caller)
				}
			case m.writes:
				assert.True(t, m.binds, "%s writes or locks rows: take its project from q.forWrite, or q.boundTo for a plain project id", name)
			case !bound(name, map[string]bool{}):
				assert.Regexp(t, readName, name, "%s takes a scope and is not named as a read: take its project from q.forWrite, or q.boundTo for a plain project id", name)
			}
		})
	}
}

// scopeBinds says whether a method calls the primitives that name a project.
func scopeBinds(called []string) bool {
	return slices.Contains(called, "forWrite") || slices.Contains(called, "boundTo")
}

// boundToScope says whether a call of boundTo binds the project the method was
// given, and no other.
func boundToScope(call *ast.CallExpr, scope string) bool {
	if len(call.Args) != 1 {
		return false
	}
	ident, ok := call.Args[0].(*ast.Ident)
	return ok && ident.Name == scope
}

// A bound transaction puts the project around a caller's batch, and refuses a
// copy, which cannot travel inside the bind.
func TestBoundTransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	inner := &batchCaptureTx{}
	tx, ok := New(inner).boundTo(unitScopeProjectID).db.(pgx.Tx)
	require.True(t, ok)

	t.Run("DB-025 a batch travels inside the bind", func(t *testing.T) {
		t.Parallel()
		batch := &pgx.Batch{}
		batch.Queue("SELECT 1")
		batch.Queue("SELECT 2")
		require.NoError(t, tx.SendBatch(ctx, batch).Close())

		sent := make([]string, 0, len(inner.sent))
		for _, query := range inner.sent {
			sent = append(sent, query.SQL)
		}
		assert.Equal(t, []string{saveProjectSQL, setProjectSQL, "SELECT 1", "SELECT 2", restoreProjectSQL}, sent)
		assert.Equal(t, []any{unitScopeProjectID}, inner.sent[1].Arguments)
		assert.Equal(t, 2, batch.Len(), "the caller's batch is not changed")
	})
	t.Run("DB-025 a copy is refused", func(t *testing.T) {
		t.Parallel()
		_, err := tx.CopyFrom(ctx, pgx.Identifier{"job_groups"}, nil, nil)
		assert.ErrorIs(t, err, errCannotBind)
	})
}

// batchCaptureTx records the batch it is asked to send.
type batchCaptureTx struct {
	fakeTx
	sent []*pgx.QueuedQuery
}

func (t *batchCaptureTx) SendBatch(ctx context.Context, batch *pgx.Batch) pgx.BatchResults {
	t.sent = batch.QueuedQueries
	return fakeBatch(ctx, &t.fakeTx, batch)
}
