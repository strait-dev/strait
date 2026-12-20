package store

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	writeSQL = regexp.MustCompile(`(?i)\b(INSERT\s+INTO|UPDATE\s+[a-z_]+(\s+(AS\s+)?[a-z]+)?\s+SET|DELETE\s+FROM|FOR\s+(NO\s+KEY\s+)?UPDATE)\b`)
	// readName is how a method that only reads is named.
	readName = regexp.MustCompile(`^([Gg]et|[Ll]ist|Lookup|Read|[Cc]ount|[Ss]um|Is|Has|Open|UsageCommitted|runsInScope|requireRunsInScope|requireRunHeld|refusedRunTokenWrite|EnsureRunActiveForAttempt|environmentChain|RunJobID|TriggerKeyRunID|ApprovedCostBudgets|CostBudgetsForJob|CostBudgetsForRun|Stream(Jobs|Pipelines|Runs|AuditEvents)|[Vv]erify(AuditChain|RecordChain)|DLQDepth|has(ProjectAdmin)|UserHasProjectAccess|requireOrgMember|requireWritableProject|requireCurrentProjectContext|checkSecretJob|checkJobUnused|ensureParentRoleInProject|refused(DeliveryRetry|JobUpdate|EnvironmentUpdate)|secretEnvironmentID|signingKeyForHead|openAuditSigningKey|open(Value|EnvironmentValues|EndpointSecrets)|seal(Value|Variables)|hiddenValueHasher|chainVariables|prepareRecordEntry|CronFireKept|[cC]heckPipelineLoop|CheckPipelineStart|FirstReplayOf|WorkflowRunLimits|acquireWebhookProjectLimitLock|(lock|share)ProjectConfig|(held|remember)ConfigLock|holdSend)`)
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
		"cancelDescendantsOf":         "the one body of CancelDescendantsOfRuns, which runs for the engine under the platform scope with no project, and of the scoped form, which binds through forWrite before the call; the project id only filters",
		"lockRunTrees":                "the one body of LockRunTreesScoped and LockRunTreesToCancel, which bind through forWrite before the call; the project id only filters",
		"cancelJobRunsByPipelineRun":  "the one body of CancelJobRunsByPipelineRun, which runs for the engine under the platform scope with no project, and of the scoped form, which binds through forWrite before the call; the project id only filters",
		"updatePipelineRunStatus":     "the one body of UpdatePipelineRunStatus, which runs for the engine under the platform scope with no project, and of the scoped form, which binds through forWrite before the call; the project id only filters",
		"updateStepRunStatus":         "the one body of UpdateStepRunStatus, which runs for the engine under the platform scope with no project, and of the scoped form, which binds through forWrite before the call; the project id only filters",
		"sweepRunIDs":                 "the sweeps run across projects under the platform scope; the project id filters the runs it locks and names no tenant to write as",
		"TryAcquireCronFire":          "joins the transaction bound to the context so the claim commits with the fire it stands for; bindCronFireScope holds the project to that scope",
		"KeepCronFire":                "joins the transaction bound to the context so the claim commits with the fire it stands for; bindCronFireScope holds the project to that scope",
		"createRunCheckpointLocked":   "runs in the transaction of CreateRunCheckpoint, which carries no project when the run token already fixed the run, and of the attempt variant, which binds",
		"SetProjectContext":           "is the primitive that names a project for the rest of a transaction, for callers that begin one themselves",
		"boundTo":                     "is the binding",
		"forRecord":                   "is the binding of a record's project",
		"AnnounceProjectDelete":       "appends to the platform chain under a SystemScope; the project it names is the one deleted, not a tenant to write as",
		"insertRecordEntry":           "is the Record writer, which appends the entries of many projects in one batch under the audit platform reason",
		"admitChild":                  "runs in StartWorkflowChildAdmitted, which the timer driver of workflow waits calls across projects under the platform scope; the project id names the run quota to admit against, not a tenant to write as",
		"holdChildAtLimit":            "runs in StartWorkflowChildAdmitted under the platform scope of the timer driver; the project id is the column of the invoke timer row it arms again, not a tenant to write as",
		"RearmWorkflowTimer":          "the timer driver of workflow waits runs across projects under the platform scope; the project id is the column of the timer row it writes again, not a tenant to write as",
	}
	// boundByCaller are the helpers that write or lock on the transaction or the
	// bound queries of their caller. TestScopedWritesBind requires every caller to
	// bind first.
	boundByCaller = []string{
		"deleteJobTx", "deleteWebhookSubscriptionLocked", "moveWebhookDeliveries", "tryAcquireWithAdvisoryLock", "claimIdempotencyKey", "getIdempotencyKey",
		"dropAuditEventDeadletterWithAuditTx", "replayAuditEventDeadletterTx",
		"createNotificationChannelWithProjectLimitLocked", "createWebhookSubscriptionWithLimitsLocked", "takePipelineRunPlace",
		"publishPipelineLocked", "lockPipelineGraph", "lockPipelineGraphFor", "createCanaryDeployment",
		"checkEnvironmentParent", "lockEnvironmentTree",
		"holdEventKey",
		"registerWorkflowsTx", "lockWorkflowsForRegistration", "registerWorkflowEndpoint", "insertWorkflowVersions",
		"moveWorkflowVersions", "setCurrentWorkflowVersions", "setWorkflowPolicies", "lockWorkflowForTrigger", "triggerWorkflowTx", "workflowTriggerKeyHolder",
		"lockWorkflowCall", "moveWorkflowCall", "endWorkflowCallInTx", "settleWorkflowCall",
		"openWorkflowWaits", "lockWorkflowWaitRun", "holdWorkflowEventKeys",
		"lockWorkflowControl", "pauseWorkflowRunNow", "closeCostHoldOfPause", "workflowRunNotCanceled",
		"changeConfig", "insertJob", "writeJobVersion", "deleteEnvironmentRow",
		"startWebhookURLReview", "endWebhookURLReview", "releaseWaitingWebhooks", "releaseWaitingWebhooksOnce", "lockWebhookURLReview",
		"lockScheduleTarget", "checkScheduleAgainstProject", "changeSchedule", "holdScheduleFire", "holdPipelineFire",
		"insertWebhookSubscription", "requireWebhookSubscriptionRoom", "requireRoomToActivate", "refusedDeliveryReplay",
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
			// A write may instead carry its project in a struct it is given, a
			// worker or a run or a delivery: any parameter whose ProjectID the
			// method reads.
			structs := projectStructs(fn)
			if receiver, ok := fn.Recv.List[0].Type.(*ast.StarExpr); !ok || scope == "" && len(structs) == 0 ||
				mustBe[*ast.Ident](receiver.X).Name != "Queries" {
				continue
			}
			var carries func(expr ast.Expr) bool
			carries = func(expr ast.Expr) bool {
				switch e := expr.(type) {
				case *ast.Ident:
					return e.Name == scope && scope != "" || slices.Contains(structs, e.Name)
				case *ast.SelectorExpr:
					ident, ok := e.X.(*ast.Ident)
					return ok && slices.Contains(structs, ident.Name) && e.Sel.Name == "ProjectID"
				case *ast.CallExpr:
					// A method of the scope, as in chain.ProjectID.
					return carries(e.Fun)
				}
				return false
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
					m.binds = m.binds || selector.Sel.Name == "forWrite" || (selector.Sel.Name == "boundTo" || selector.Sel.Name == "forRecord") && len(n.Args) > 0 && carries(n.Args[len(n.Args)-1])
					if slices.ContainsFunc(n.Args, carries) {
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
	return slices.Contains(called, "forWrite") || slices.Contains(called, "boundTo") || slices.Contains(called, "forRecord")
}

// projectStructs returns the parameters of fn, other than the context, whose
// ProjectID the body reads.
func projectStructs(fn *ast.FuncDecl) []string {
	var params []string
	for _, param := range fn.Type.Params.List {
		switch typ := param.Type.(type) {
		case *ast.StarExpr, *ast.SelectorExpr:
		case *ast.Ident:
			if typ.Name == "string" || typ.Name == "int" || typ.Name == "bool" || typ.Name == "any" {
				continue
			}
		default:
			continue
		}
		for _, name := range param.Names {
			params = append(params, name.Name)
		}
	}
	var found []string
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		if selector, ok := node.(*ast.SelectorExpr); ok && selector.Sel.Name == "ProjectID" {
			if ident, ok := selector.X.(*ast.Ident); ok && slices.Contains(params, ident.Name) && !slices.Contains(found, ident.Name) {
				found = append(found, ident.Name)
			}
		}
		return true
	})
	return found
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
		assert.Equal(t, []string{saveProjectSQL, bindProjectSQL, "SELECT 1", "SELECT 2", restoreProjectSQL}, sent)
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

// A record names its project in a struct, which is data and not authority: a
// context that names another project turns the write back, one that names none
// gets the record's project bound, and a record with no project is not touched.
func TestForRecord(t *testing.T) {
	t.Parallel()

	t.Run("DB-025 a context that names another project refuses the write before any statement", func(t *testing.T) {
		t.Parallel()
		inner := &batchCaptureTx{}
		q := New(inner).forRecord(ProjectScopedContext(context.Background(), "proj-a"), "proj-b")
		_, err := q.db.Exec(context.Background(), "UPDATE workers SET status = 'x'")
		require.ErrorIs(t, err, ErrScopeMismatch)
		assert.Empty(t, inner.sent)
		_, err = mustBe[TxBeginner](q.db).Begin(context.Background())
		require.ErrorIs(t, err, ErrScopeMismatch)
		require.ErrorIs(t, q.db.QueryRow(context.Background(), "SELECT 1").Scan(), ErrScopeMismatch)
	})
	t.Run("DB-025 the same project, no scope and a platform reason bind the record's project", func(t *testing.T) {
		t.Parallel()
		for name, ctx := range map[string]context.Context{
			"same project":    ProjectScopedContext(context.Background(), "proj-b"),
			"no scope":        context.Background(),
			"platform reason": PlatformContext(context.Background(), PlatformExecutor),
		} {
			inner := &batchCaptureTx{}
			q := New(inner).forRecord(ctx, "proj-b")
			_, err := q.db.Exec(ctx, "UPDATE workers SET status = 'x'")
			require.NoError(t, err, name)
			require.Len(t, inner.sent, 4, name)
			assert.Equal(t, []any{"proj-b"}, inner.sent[1].Arguments, name)
		}
	})
	t.Run("DB-025 a record with no project is left as it is", func(t *testing.T) {
		t.Parallel()
		inner := &batchCaptureTx{}
		q := New(inner)
		assert.Same(t, q, q.forRecord(ProjectScopedContext(context.Background(), "proj-a"), ""))
	})
}

// planSQL returns the statements a bind adds around one statement.
func planSQL(ctx context.Context, binding projectBinding) (before, after []string) {
	pre, post := binding.plan(ctx)
	for _, query := range pre {
		before = append(before, query.SQL)
	}
	for _, query := range post {
		after = append(after, query.SQL)
	}
	return before, after
}

// A bind adds only what the session does not already say.
func TestBindPlan(t *testing.T) {
	t.Parallel()
	const mine, other = "proj-mine", "proj-other"
	ctx := context.Background()
	scoped := &ctxAwareDBTX{pool: &ScopedPool{}}
	named := ProjectScopedContext(ctx, mine)
	inTx := func(session string, known bool) context.Context {
		tx := pgx.Tx(&batchCaptureTx{})
		if known {
			tx = TxScopedTo(tx, session)
		}
		return ContextWithTx(ctx, tx)
	}

	cases := []struct {
		name    string
		binding projectBinding
		ctx     context.Context //nolint:containedctx // Each case of the table is a different caller context.
		before  []string
		after   []string
	}{
		{"DB-025 a transaction of the project binds nothing", projectBinding{db: scoped, projectID: mine}, inTx(mine, true), nil, nil},
		{
			"DB-025 a transaction of another project names the project and puts its own back",
			projectBinding{db: scoped, projectID: mine},
			inTx(other, true),
			[]string{bindProjectSQL},
			[]string{bindProjectSQL},
		},
		{
			"DB-025 a transaction of no project names the project and puts none back",
			projectBinding{db: scoped, projectID: mine},
			inTx("", true),
			[]string{bindProjectSQL},
			[]string{bindProjectSQL},
		},
		{
			"DB-025 a transaction that knows no project saves, binds and restores",
			projectBinding{db: scoped, projectID: mine},
			inTx("", false),
			[]string{saveProjectSQL, bindProjectSQL},
			[]string{restoreProjectSQL},
		},
		{
			"DB-025 a record in a transaction that knows no project binds only if the session is free",
			projectBinding{db: scoped, projectID: mine, soft: true},
			inTx("", false),
			[]string{saveProjectSQL, bindFreeProjectSQL},
			[]string{restoreProjectSQL},
		},
		{"DB-025 a record leaves a transaction of another project to the policy", projectBinding{db: scoped, projectID: mine, soft: true}, inTx(other, true), nil, nil},
		{
			"DB-025 a record binds a transaction of no project",
			projectBinding{db: scoped, projectID: mine, soft: true},
			inTx("", true),
			[]string{bindProjectSQL},
			[]string{bindProjectSQL},
		},
		{"DB-025 a pool that scopes the context binds nothing for its project", projectBinding{db: scoped, projectID: mine}, named, nil, nil},
		{
			"DB-025 a pool binds a project the context does not name, with nothing to put back",
			projectBinding{db: scoped, projectID: mine},
			ProjectScopedContext(ctx, other),
			[]string{bindProjectSQL},
			nil,
		},
		{"DB-025 a pool with no scope binds the project", projectBinding{db: scoped, projectID: mine}, ctx, []string{bindProjectSQL}, nil},
		{
			"DB-025 a pool that does not scope the context binds even its project",
			projectBinding{db: &ctxAwareDBTX{pool: &batchCaptureTx{}}, projectID: mine},
			named,
			[]string{bindProjectSQL},
			nil,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			before, after := planSQL(tc.ctx, tc.binding)
			assert.Equal(t, tc.before, before)
			assert.Equal(t, tc.after, after)
		})
	}

	t.Run("DB-025 a transaction of no project puts back the empty project", func(t *testing.T) {
		t.Parallel()
		before, after := projectBinding{db: scoped, projectID: mine}.plan(ContextWithTx(ctx, TxScopedTo(&batchCaptureTx{}, "")))
		require.Len(t, before, 1)
		assert.Equal(t, []any{mine}, before[0].Arguments)
		require.Len(t, after, 1)
		assert.Equal(t, []any{""}, after[0].Arguments)
	})

	t.Run("DB-025 a transaction follows a project set through it", func(t *testing.T) {
		t.Parallel()
		tx := TxScopedTo(&batchCaptureTx{}, mine)
		_, err := tx.Exec(ctx, setProjectContextSQL, other)
		require.NoError(t, err)
		project, known := TxProject(tx)
		assert.True(t, known)
		assert.Equal(t, other, project)

		_, err = tx.Exec(ctx, enterPlatformSQL)
		require.NoError(t, err)
		_, known = TxProject(tx)
		assert.False(t, known, "a transaction that entered the platform scope names no project it can vouch for")
	})
	t.Run("DB-025 a rolled back savepoint names the project it began with", func(t *testing.T) {
		t.Parallel()
		for name, rollback := range map[string]error{"rolled back": nil, "ended before": pgx.ErrTxClosed, "failed": errors.New("lost connection")} {
			parent := &batchCaptureTx{}
			parent.beginFn = func(context.Context) (pgx.Tx, error) { return endedSavepoint{err: rollback}, nil }
			tx := TxScopedTo(parent, mine)
			nested, err := tx.Begin(ctx)
			require.NoError(t, err)
			_, err = nested.Exec(ctx, setProjectContextSQL, other)
			require.NoError(t, err)
			project, known := TxProject(tx)
			require.True(t, known)
			require.Equal(t, other, project)

			require.ErrorIs(t, nested.Rollback(ctx), rollback)

			project, known = TxProject(tx)
			switch name {
			case "rolled back":
				assert.True(t, known)
				assert.Equal(t, mine, project, "the server puts back what the savepoint found")
			case "ended before":
				assert.True(t, known)
				assert.Equal(t, other, project, "nothing was undone")
			default:
				assert.False(t, known)
			}
		}
	})
}

// endedSavepoint is a savepoint that runs any statement and answers its rollback with err.
type endedSavepoint struct {
	pgx.Tx

	err error
}

func (endedSavepoint) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}

func (s endedSavepoint) Rollback(context.Context) error { return s.err }
