package store

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

const (
	scopedUnitEnvironmentID = "01890000-0000-7000-8000-000000000002"
	scopedUnitOtherID       = "01890000-0000-7000-8000-000000000003"
)

// scopedRefusingDB fails the test on any statement, and offers Begin so that
// calls needing a transaction are refused for their scope and not for the
// handle.
type scopedRefusingDB struct{ t *testing.T }

func (d scopedRefusingDB) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	d.t.Errorf("statement sent: %s", sql)
	return pgconn.CommandTag{}, nil
}

func (d scopedRefusingDB) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	d.t.Errorf("statement sent: %s", sql)
	return &mockRows{}, nil
}

func (d scopedRefusingDB) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	d.t.Errorf("statement sent: %s", sql)
	return &mockRow{}
}

func (d scopedRefusingDB) Begin(context.Context) (pgx.Tx, error) {
	d.t.Error("transaction opened")
	return nil, assert.AnError
}

type scopedCall struct {
	name string
	run  func(ctx context.Context, q *Queries, project ProjectScope, tenant TenantScope) error
}

// scopedTenantCalls is every statement that runs inside one project.
func scopedTenantCalls() []scopedCall {
	const id, key = scopedUnitOtherID, "idempotency-key"
	return []scopedCall{
		{"GetProject", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			_, err := q.GetProject(ctx, p)
			return err
		}},
		{"DeleteProject", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			return q.DeleteProject(ctx, p)
		}},
		{"CheckPipelineStart", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			_, err := q.CheckPipelineStart(ctx, p, "pipeline", 1)
			return err
		}},
		{"CreateEnvironment", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			return q.CreateEnvironment(ctx, p, &domain.Environment{Name: "n", Slug: "s"})
		}},
		{"CreateEnvironmentWithOrgLimit", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			return q.CreateEnvironmentWithOrgLimit(ctx, p, &domain.Environment{Name: "n", Slug: "s"}, "org-1", 3)
		}},
		{"GetEnvironment", func(ctx context.Context, q *Queries, _ ProjectScope, s TenantScope) error {
			_, err := q.GetEnvironment(ctx, s, id)
			return err
		}},
		{"ListEnvironments", func(ctx context.Context, q *Queries, _ ProjectScope, s TenantScope) error {
			_, err := q.ListEnvironments(ctx, s, 10, nil)
			return err
		}},
		{"UpdateEnvironment", func(ctx context.Context, q *Queries, _ ProjectScope, s TenantScope) error {
			return q.UpdateEnvironment(ctx, s, &domain.Environment{ID: id})
		}},
		{"DeleteEnvironment", func(ctx context.Context, q *Queries, _ ProjectScope, s TenantScope) error {
			return q.DeleteEnvironment(ctx, s, id)
		}},
		{"GetResolvedEnvironmentVariables", func(ctx context.Context, q *Queries, _ ProjectScope, s TenantScope) error {
			_, err := q.GetResolvedEnvironmentVariables(ctx, s, id)
			return err
		}},
		{"LookupResolvedEnvironmentVariable", func(ctx context.Context, q *Queries, _ ProjectScope, s TenantScope) error {
			_, _, err := q.LookupResolvedEnvironmentVariable(ctx, s, id, "ENDPOINT_URL")
			return err
		}},
		{"CreateJobGroup", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			return q.CreateJobGroup(ctx, p, &domain.JobGroup{Name: "n", Slug: "s"})
		}},
		{"GetJobGroup", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			_, err := q.GetJobGroup(ctx, p, id)
			return err
		}},
		{"ListJobGroups", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			_, err := q.ListJobGroups(ctx, p, 10, nil)
			return err
		}},
		{"UpdateJobGroup", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			return q.UpdateJobGroup(ctx, p, &domain.JobGroup{ID: id})
		}},
		{"DeleteJobGroup", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			return q.DeleteJobGroup(ctx, p, id)
		}},
		{"ListJobsByGroup", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			_, err := q.ListJobsByGroup(ctx, p, id, 10, nil)
			return err
		}},
		{"PauseJobsByGroup", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			return q.PauseJobsByGroup(ctx, p, id)
		}},
		{"ResumeJobsByGroup", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			return q.ResumeJobsByGroup(ctx, p, id)
		}},
		{"GetJobGroupStats", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			_, err := q.GetJobGroupStats(ctx, p, id)
			return err
		}},
		{"TryAcquireIdempotencyKey", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			_, _, _, _, err := q.TryAcquireIdempotencyKey(ctx, p, key, "", time.Minute)
			return err
		}},
		{"CompleteIdempotencyKey", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			return q.CompleteIdempotencyKey(ctx, p, key, http.StatusOK, nil, nil)
		}},
		{"DeleteIdempotencyKey", func(ctx context.Context, q *Queries, p ProjectScope, _ TenantScope) error {
			_, err := q.DeleteIdempotencyKey(ctx, p, key)
			return err
		}},
	}
}

func TestScopedStoreRefusesMissingScope(t *testing.T) {
	t.Parallel()

	t.Run("DB-013 a constructor refuses an empty id", func(t *testing.T) {
		t.Parallel()
		_, err := NewProjectScope("")
		require.ErrorIs(t, err, ErrMissingScope)
		_, err = NewScope("", scopedUnitEnvironmentID)
		require.ErrorIs(t, err, ErrMissingScope)
		_, err = NewScope(unitScopeProjectID, "")
		require.ErrorIs(t, err, ErrMissingScope)
		_, err = NewOrgScope("")
		require.ErrorIs(t, err, ErrMissingScope)
		_, err = New(scopedRefusingDB{t}).ResolveOrgScope(context.Background(), "")
		require.ErrorIs(t, err, ErrMissingScope)
	})

	for _, call := range scopedTenantCalls() {
		t.Run("DB-013 zero scope sends nothing: "+call.name, func(t *testing.T) {
			t.Parallel()
			err := call.run(context.Background(), New(scopedRefusingDB{t}), ProjectScope{}, Scope{})
			require.ErrorIs(t, err, ErrMissingScope)
		})
	}

	t.Run("DB-013 a nil tenant scope is missing", func(t *testing.T) {
		t.Parallel()
		_, err := New(scopedRefusingDB{t}).GetEnvironment(context.Background(), nil, scopedUnitOtherID)
		require.ErrorIs(t, err, ErrMissingScope)
	})

	t.Run("DB-013 zero organization and system scopes send nothing", func(t *testing.T) {
		t.Parallel()
		ctx, q := context.Background(), New(scopedRefusingDB{t})
		_, err := q.ListProjectsByOrg(ctx, OrgScope{})
		require.ErrorIs(t, err, ErrMissingScope)
		_, err = q.CountProjectsByOrg(ctx, OrgScope{})
		require.ErrorIs(t, err, ErrMissingScope)
		_, err = q.ListRunsByOrg(ctx, OrgScope{}, 10, nil)
		require.ErrorIs(t, err, ErrMissingScope)
		_, err = q.ListJobsByOrg(ctx, OrgScope{}, 10, nil)
		require.ErrorIs(t, err, ErrMissingScope)
		_, err = q.CleanExpiredIdempotencyKeys(ctx, SystemScope{})
		require.ErrorIs(t, err, ErrMissingScope)
	})
}

func TestScopedStoreRefusesMalformedScopeIDs(t *testing.T) {
	t.Parallel()

	malformed := map[string]string{
		"word":       "project-1",
		"sql shaped": "' OR '1'='1",
		"nil uuid":   uuid.Nil.String(),
		"braced":     "{" + unitScopeProjectID + "}",
	}
	for name, id := range malformed {
		for _, call := range scopedTenantCalls() {
			t.Run("DB-014 "+name+" project id is invalid and sends nothing: "+call.name, func(t *testing.T) {
				t.Parallel()
				scope := ProjectScope{projectID: id}

				err := call.run(context.Background(), New(scopedRefusingDB{t}), scope, scope)

				var invalid *domain.InvalidIDError
				require.ErrorAs(t, err, &invalid)
				status, _, _ := RefusalOf(err)
				assert.Equal(t, http.StatusBadRequest, status, "the API answers 400 from the error itself")
			})
		}
	}

	t.Run("DB-014 a malformed environment id is invalid and sends nothing", func(t *testing.T) {
		t.Parallel()
		scope, err := NewScope(unitScopeProjectID, "'; DROP TABLE environments; --")
		require.NoError(t, err)

		_, err = New(scopedRefusingDB{t}).GetEnvironment(context.Background(), scope, scopedUnitOtherID)

		var invalid *domain.InvalidIDError
		require.ErrorAs(t, err, &invalid)
	})
}

func TestScopeStampsInsertedRows(t *testing.T) {
	t.Parallel()

	project := scopedProject(unitScopeProjectID)
	environment, err := NewScope(unitScopeProjectID, scopedUnitEnvironmentID)
	require.NoError(t, err)

	t.Run("DB-010 empty tenant columns are filled from the scope", func(t *testing.T) {
		t.Parallel()
		projectID, environmentID := "", ""
		require.NoError(t, environment.Stamp(&projectID, &environmentID))
		assert.Equal(t, unitScopeProjectID, projectID)
		assert.Equal(t, scopedUnitEnvironmentID, environmentID)

		projectID = ""
		require.NoError(t, project.Stamp(&projectID))
		assert.Equal(t, unitScopeProjectID, projectID)
	})

	t.Run("DB-011 a row naming another environment is refused unchanged", func(t *testing.T) {
		t.Parallel()
		projectID, environmentID := "", scopedUnitOtherID
		require.ErrorIs(t, environment.Stamp(&projectID, &environmentID), ErrScopeMismatch)
		assert.Empty(t, projectID)
		assert.Equal(t, scopedUnitOtherID, environmentID)
	})

	inserts := map[string]func(ctx context.Context, q *Queries) error{
		"CreateEnvironment": func(ctx context.Context, q *Queries) error {
			return q.CreateEnvironment(ctx, project, &domain.Environment{ProjectID: scopedUnitOtherID})
		},
		"CreateEnvironmentWithOrgLimit": func(ctx context.Context, q *Queries) error {
			return q.CreateEnvironmentWithOrgLimit(ctx, project, &domain.Environment{ProjectID: scopedUnitOtherID}, "org-1", 3)
		},
		"UpdateEnvironment": func(ctx context.Context, q *Queries) error {
			return q.UpdateEnvironment(ctx, project, &domain.Environment{ID: scopedUnitOtherID, ProjectID: scopedUnitOtherID})
		},
		"CreateJobGroup": func(ctx context.Context, q *Queries) error {
			return q.CreateJobGroup(ctx, project, &domain.JobGroup{ProjectID: scopedUnitOtherID})
		},
		"UpdateJobGroup": func(ctx context.Context, q *Queries) error {
			return q.UpdateJobGroup(ctx, project, &domain.JobGroup{ID: scopedUnitOtherID, ProjectID: scopedUnitOtherID})
		},
	}
	for name, insert := range inserts {
		t.Run("DB-011 another project in the payload is refused before SQL: "+name, func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, insert(context.Background(), New(scopedRefusingDB{t})), ErrScopeMismatch)
		})
	}
}

func TestProjectWideTablesTakeNoEnvironment(t *testing.T) {
	t.Parallel()

	environment, err := NewScope(unitScopeProjectID, scopedUnitEnvironmentID)
	require.NoError(t, err)

	t.Run("DB-012 an environment bound scope is refused, not widened", func(t *testing.T) {
		t.Parallel()
		_, err := ProjectOnly(environment)
		require.ErrorIs(t, err, ErrEnvironmentNotAllowed)

		got, err := ProjectOnly(scopedProject(unitScopeProjectID))
		require.NoError(t, err)
		assert.Equal(t, unitScopeProjectID, got.ProjectID())
	})

	t.Run("DB-012 job group and idempotency queries do not accept an environment scope", func(t *testing.T) {
		t.Parallel()
		queries := reflect.TypeFor[*Queries]()
		for _, name := range []string{
			"CreateJobGroup", "GetJobGroup", "ListJobGroups", "UpdateJobGroup", "DeleteJobGroup",
			"ListJobsByGroup", "PauseJobsByGroup", "ResumeJobsByGroup", "GetJobGroupStats",
			"TryAcquireIdempotencyKey", "CompleteIdempotencyKey", "DeleteIdempotencyKey",
		} {
			method, ok := queries.MethodByName(name)
			require.True(t, ok, name)
			// In(0) is the receiver and In(1) the context.
			assert.Equal(t, reflect.TypeFor[ProjectScope](), method.Type.In(2), name)
		}
		assert.False(t, reflect.TypeFor[Scope]().AssignableTo(reflect.TypeFor[ProjectScope]()))
	})
}

func TestScopeCannotBeWidened(t *testing.T) {
	t.Parallel()

	t.Run("DB-026 scopes have private fields and no method that changes them", func(t *testing.T) {
		t.Parallel()
		for _, typ := range []reflect.Type{
			reflect.TypeFor[ProjectScope](),
			reflect.TypeFor[Scope](),
			reflect.TypeFor[OrgScope](),
			reflect.TypeFor[SystemScope](),
		} {
			for field := range typ.Fields() {
				assert.False(t, field.IsExported(), "%s.%s is writable", typ.Name(), field.Name)
			}
			assert.Equal(t, typ.NumMethod(), reflect.PointerTo(typ).NumMethod(),
				"%s has a pointer receiver method that could change it", typ.Name())
		}
	})

	t.Run("DB-026 the organization project list is copied in and out", func(t *testing.T) {
		t.Parallel()
		ids := []string{unitScopeProjectID}
		org, err := NewOrgScope("org-1", ids...)
		require.NoError(t, err)

		ids[0] = scopedUnitOtherID
		org.ProjectIDs()[0] = scopedUnitOtherID

		assert.Equal(t, []string{unitScopeProjectID}, org.ProjectIDs())
	})
}

// TestScopedFilesHaveNoUnscopedStatement keeps a new query in a scoped file
// from being written without a scope. The ban on database access outside this
// package is the depguard rule that internal/depguardcheck verifies.
func TestScopedFilesHaveNoUnscopedStatement(t *testing.T) {
	t.Parallel()

	withoutScope := map[string]string{
		"CreateProject":      "creates the tenant, so there is none yet",
		"ProvisionProject":   "creates the tenant, so there is none yet",
		"TryAcquireCronFire": "builds the project scope from the id it is given",
	}
	scopes := map[string]bool{"ProjectScope": true, "TenantScope": true, "OrgScope": true, "SystemScope": true}

	t.Run("DB-024 every exported query in a scoped file takes a scope", func(t *testing.T) {
		t.Parallel()
		checked := 0
		for _, name := range []string{"projects.go", "environments.go", "idempotency.go", "job_groups.go"} {
			file, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
			require.NoError(t, err)
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok || fn.Recv == nil || !fn.Name.IsExported() {
					continue
				}
				if _, ok := withoutScope[fn.Name.Name]; ok {
					continue
				}
				checked++
				params := fn.Type.Params.List
				require.GreaterOrEqual(t, len(params), 2, "%s: %s takes no scope", name, fn.Name.Name)
				typ, ok := params[1].Type.(*ast.Ident)
				assert.True(t, ok && scopes[typ.Name], "%s: %s must take a scope after the context", name, fn.Name.Name)
			}
		}
		assert.Greater(t, checked, 20)
	})
}

// TestRequestCodeCannotReachSystemAccess keeps cross-project access out of the
// code that serves requests.
func TestRequestCodeCannotReachSystemAccess(t *testing.T) {
	t.Parallel()

	references := func(t *testing.T, root string, names ...string) []string {
		t.Helper()
		var found []string
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			src, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, src, 0)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(node ast.Node) bool {
				sel, ok := node.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				for _, name := range names {
					if sel.Sel.Name == name {
						found = append(found, filepath.ToSlash(path)+" "+name)
					}
				}
				return true
			})
			return nil
		})
		require.NoError(t, err)
		return found
	}

	t.Run("DB-025 the API and gRPC layers never name system access", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, references(t, "../rest", "NewSystemScope", "SystemScope", "CleanExpiredIdempotencyKeys"))
	})

	t.Run("DB-025 only the access module builds an organization scope", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, references(t, "../rest", "ResolveOrgScope", "NewOrgScope"))
		assert.Equal(t, []string{"../access/organizations.go ResolveOrgScope"},
			references(t, "../access", "ResolveOrgScope", "NewOrgScope"))
	})
}

// platformAccess is every function that asks to read across projects, with how
// many times it asks. A statement runs under row level security for one project
// unless it was reached through one of these. Adding an entry widens what the
// server can read, so say why in the review.
var platformAccess = map[string]int{
	// Background services, each started under its reason, and the checks the
	// process runs on itself.
	"cmd/strait/main.go runServe": 1,
	// strait seed-dev reads whether the instance is empty and creates the first tenant, in development only.
	"cmd/strait/main.go runSeedDev":                     1,
	"cmd/strait/pools.go goPlatform":                    1,
	"cmd/strait/pools.go CountAuditEventsDeadletter":    1,
	"cmd/strait/services.go registerWorkerHealthChecks": 1,
	"cmd/strait/services.go registerWorkerMetrics":      2,
	"cmd/strait/services.go startGRPCServer":            1,
	"cmd/strait/services.go startLogDrainWorker":        1,
	"cmd/strait/services.go startNotificationWorker":    1,
	"cmd/strait/services.go startOutboxRelay":           1,
	"cmd/strait/services.go startQueueHealthSampler":    1,
	"cmd/strait/services.go startWebhookWorker":         2,
	"cmd/strait/services.go startExecutor":              3,
	"cmd/strait/services.go startScheduler":             1,
	"cmd/strait/ticker.go startQueueTicker":             1,
	"cmd/strait/services.go startJobDependentsListener": 1,
	"cmd/strait/usage.go startBudgetRelease":            1,
	"cmd/strait/usage.go startGatewayLimits":            1,
	"cmd/strait/usage.go startUsageLeases":              1,
	"cmd/strait/usage.go startUsageReconcile":           1,

	// Requests: an operator or an organization route that names no project, and
	// an organization read after its own authorization.
	"internal/rest/api_keys.go useOrgWideAPIKeyListContext": 2,
	"internal/rest/database_scope.go databaseScope":         2,
	"internal/rest/org_queries.go handleListOrgRuns":        1,
	"internal/rest/usage.go organizationReadContext":        1,
	"internal/store/read_scope.go ContextAcrossProjects":    1,

	// Credentials are looked up before the caller's project is known.
	"internal/rest/auth_prefetch.go newAuthPrefetch":     1,
	"internal/workers/auth.go queryAPIKeyResolver":       1,
	"internal/rest/middleware.go apiKeyAuth":             1,
	"internal/rest/middleware.go databaseScopeFor":       2,
	"internal/rest/middleware.go lookupAPIKeyForAuth":    2,
	"internal/rest/sdk.go admitRunToken":                 1,
	"internal/rest/support_grants.go lookupSupportGrant": 1,

	// The audit drainer writes the entries of every project.
	"internal/rest/audit_emit.go auditWriterContext": 1,

	// An engine routes the worker runs of every project, by statements that check each run's own.
	"cmd/strait/engine_workers.go startEngineSender":               1,
	"cmd/strait/gateway_workers.go startTaskDelivery":              1,
	"internal/workers/selector.go SnapshotWorkerQueueAvailability": 1,

	// The engine of code-first workflows calls and saves the runs of every project. A group of saves holds the
	// saves of many projects, and its statement checks the project each save names against the run. The sweep of
	// call leases lists the stale calls of every project, and ends each in the scope of its own.
	"internal/store/workflow_call.go GetWorkflowCallRun":      1,
	"internal/store/workflow_call_open.go OpenWorkflowCall":   1,
	"internal/store/workflow_call.go GetWorkflowRetryPolicy":  1,
	"internal/store/workflow_journal.go SaveWorkflowSteps":    1,
	"internal/store/workflow_lease.go ListStaleWorkflowCalls": 1,
	// The health sample of the metrics counts the workflow runs of every project and names none.
	"internal/store/workflow_health.go SampleWorkflowHealth": 1,

	// The timer drivers of workflow waits and of the children of closed invokes, one transaction each.
	"internal/workflows/wait_timers.go FireTaken": 2,

	// One transaction each.
	"internal/bigvalue/sweep.go Backlog":                                                       1,
	"internal/bigvalue/sweep.go Sweep":                                                         1,
	"internal/events/export.go fenced":                                                         1,
	"internal/events/owed.go oldestOwed":                                                       1,
	"internal/events/owed.go retrySink":                                                        1,
	"internal/events/relay.go checkBacklog":                                                    1,
	"internal/events/relay.go publishBatch":                                                    1,
	"internal/store/audit_record_purge.go PurgeRecordBatch":                                    1,
	"internal/store/cost_counters.go ExpireCostReservations":                                   1,
	"internal/store/api_keys.go ListJobsByOrg":                                                 1,
	"internal/store/api_keys.go ListRunsByOrg":                                                 1,
	"internal/store/count_helpers.go CountCronJobsByOrg":                                       1,
	"internal/store/count_helpers.go CountEnvironmentsByOrg":                                   1,
	"internal/store/count_helpers.go CountLogDrainsByOrg":                                      1,
	"internal/store/cost_ledger.go SumCostUse":                                                 1,
	"internal/store/platform.go acrossOrganization":                                            2,
	"internal/store/platform.go inPlatformScope":                                               1,
	"internal/store/project_purge.go PurgeProjectBatch":                                        1,
	"internal/store/sweeps.go inEveryProject":                                                  1,
	"internal/store/webhook_subscriptions.go countWebhookSubscriptionsByOrgIgnoringProjectRLS": 1,
	// The prune of the outbox, so that row level security hides no note of what a sink is owed.
	"internal/store/event_outbox.go asPlatform": 1,
	// A drop of an empty partition, so that row level security does not make a full one look empty.
	"internal/store/partitions.go DropPartitionIfEmptyWithTimeout": 1,
	"internal/store/org_members.go changeOrgMembers":               1,
	// The budget of an organization belongs to no project, and each statement names the organization.
	"internal/store/cost_budgets_change.go writeOrgCostBudget":    1,
	"internal/store/cost_budgets.go DeleteOrgCostBudget":          1,
	"internal/store/audit_record_retention.go inRecordChainScope": 1,
}

// TestPlatformAccessIsListed keeps the paths that skip a project scope few and
// named.
func TestPlatformAccessIsListed(t *testing.T) {
	t.Parallel()

	t.Run("DB-025 every path that reads across projects is listed", func(t *testing.T) {
		t.Parallel()

		asks := map[string]bool{
			"PlatformContext": true, "goPlatform": true, "EnterPlatformScope": true,
			"inPlatformScope": true, "ContextAcrossProjects": true, "acrossOrganization": true,
		}
		found := map[string]int{}
		for _, root := range []string{"../../cmd", "../../internal"} {
			err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
				if err != nil {
					return err
				}
				// The harnesses arrange the very access they test.
				if entry.IsDir() && (entry.Name() == "testutil" || entry.Name() == "crash") {
					return filepath.SkipDir
				}
				if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
					return nil
				}
				file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
				if err != nil {
					return err
				}
				for _, decl := range file.Decls {
					fn, ok := decl.(*ast.FuncDecl)
					if !ok {
						continue
					}
					ast.Inspect(fn, func(node ast.Node) bool {
						call, ok := node.(*ast.CallExpr)
						if !ok {
							return true
						}
						var name string
						switch callee := call.Fun.(type) {
						case *ast.Ident:
							name = callee.Name
						case *ast.SelectorExpr:
							name = callee.Sel.Name
						}
						if asks[name] {
							found[strings.TrimPrefix(filepath.ToSlash(path), "../../")+" "+fn.Name.Name]++
						}
						return true
					})
				}
				return nil
			})
			require.NoError(t, err)
		}

		t.Run("DB-025 only the listed functions ask to read across projects", func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, platformAccess, found)
		})
	})
}
