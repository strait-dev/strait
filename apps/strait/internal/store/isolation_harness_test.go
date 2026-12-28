//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

// The harness reads the catalog for every table with a project_id column. Each
// one is either driven from a second project below, or listed in
// isolationUnscoped with the work that will scope it. A new table in neither
// list fails the test, and so does a listed table that no longer exists.

// isolationRow is one row owned by a project, with every statement the store
// offers on it run under a scope of another project. A nil operation means the
// store has none.
type isolationRow struct {
	// get reports whether the scope can see the row.
	get func(ctx context.Context, other store.ProjectScope) (bool, error)
	// list reports whether the scope's list holds the row.
	list func(ctx context.Context, other store.ProjectScope) (bool, error)
	// update and remove attempt to change the row.
	update func(ctx context.Context, other store.ProjectScope) error
	remove func(ctx context.Context, other store.ProjectScope) error
	// where selects the row for the unchanged check.
	where string
	args  []any
}

type isolationCase func(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow

var isolationScoped = map[string]isolationCase{
	"connections":      isolationConnection,
	"environments":     isolationEnvironment,
	"idempotency_keys": isolationIdempotencyKey,
	"job_groups":       isolationJobGroup,
	"job_memory":       isolationJobMemory,
	"project_settings": isolationProjectSettings,
	"secrets":          isolationSecret,
	"runs":             isolationRun,
	"enqueue_outbox":   isolationEnqueueOutbox,

	"record_entries":     isolationRecordEntry,
	"record_heads":       isolationRecordHead,
	"record_checkpoints": isolationRecordCheckpoint,

	"billing_cost_events": isolationCostEvent,
	"cost_budgets":        isolationCostBudget,
	"cost_holds":          isolationCostHold,
	"cost_reservations":   isolationCostReservation,
	"usage_daily":         isolationUsageDaily,
	"trigger_keys":        isolationTriggerKey,
	"event_sources":       isolationEventSource,
	"events":              isolationInboundEvent,
	"usage_leases":        isolationUsageLease,

	"api_keys":             isolationAPIKey,
	"oidc_claim_mappings":  isolationOIDCClaimMapping,
	"project_member_roles": isolationMemberRole,
	"project_roles":        isolationProjectRole,
	"resource_policies":    isolationResourcePolicy,
	"tag_policies":         isolationTagPolicy,
	"support_grants":       isolationSupportGrant,

	"jobs":               isolationJob,
	"schedules":          isolationSchedule,
	"job_versions":       isolationJobVersion,
	"canary_deployments": isolationCanary,
	"batch_operations":   isolationBatchOperation,

	"project_rate_limits": isolationProjectRateLimit,

	"pipeline_dead_letters": isolationPipelineDeadLetter,

	"approval_routes":   isolationApprovalRoute,
	"approval_settings": isolationApprovalSettings,
	"approvals":         isolationApproval,

	"log_drains":              isolationLogDrain,
	"notification_channels":   isolationNotificationChannel,
	"notification_deliveries": isolationNotificationDelivery,
	"webhook_deliveries":      isolationWebhookDelivery,
	"webhook_subscriptions":   isolationWebhookSubscription,

	"webhook_url_approvals": isolationWebhookURLApproval,
	"webhook_url_reviews":   isolationWebhookURLReview,

	"project_webhook_secrets": isolationProjectWebhookSecret,
	"worker_signing_secrets":  isolationWorkerSigningSecret,
}

var isolationUnscoped = map[string]string{
	"audit_events_deadletter": "phase G",
	"audit_signing_keys":      "phase G",
	// No store query reads or writes a hold. The retention trim reads the holds
	// of the chain it trims.
	"record_legal_holds": "phase G",
	// Read and written only with the approval they belong to.
	"approval_decisions": "driven by internal/approvals",
	// Every statement takes a store.ValueOwner, which names the run as well as the project.
	"big_values":     "driven by internal/bigvalue",
	"big_value_refs": "driven by internal/bigvalue",
	// Written by a trigger on projects and read only by the system sweeps.
	"project_tombstones": "no tenant data",

	// Written for the project of the job that was triggered and drained by a
	// system loop. No caller reads them by tenant.
	"batch_buffer":     "system queue",
	"debounce_pending": "system queue",
	"run_waits":        "P5",

	// A device code is looked up by the secret codes of one sign-in, before the
	// caller has a project.
	"cli_device_codes": "looked up by its secret codes",

	"workers":      "phase 4",
	"worker_tasks": "phase 4",

	"pipeline_policies":    "phase 5",
	"pipeline_simulations": "phase 5",
	"pipeline_undo_waits":  "read and written only with its pipeline run",
	"pipeline_versions":    "phase 5",
	"pipelines":            "phase 5",

	// No route reads or writes an objective. The evaluator works across projects.
	"job_slos":  "SLO evaluator",
	"run_stats": "event relay and the reads of one job's health",
	// Its statements take a store.TenantScope.
	"deployment_versions": "driven by TestEnvironmentIsolationHarness",

	// Written only by the statements that move a run, or by the enqueue outbox
	// retention, which works across projects. No query lists them for a caller.
	"run_attempts":           "run moves",
	"run_slots":              "run moves",
	"run_cost_owed":          "run moves and the cost sweep",
	"run_parked":             "claims and releases",
	"endpoint_health_scores": "endpoint gate",
	"enqueue_outbox_history": "outbox retention",

	// Written for one project and read by the event relay, which works across
	// projects under a system scope. No query lists them for a caller.
	"event_outbox":      "event relay",
	"event_export_dead": "event relay",
	"event_sink_owed":   "event relay",
	// Written by the event relay and read by the log drain worker, which works
	// across projects. No query lists them for a caller.
	"log_drain_feed":    "log drain worker",
	"log_drain_cursors": "log drain worker",

	// Every statement of the workflow store takes a store.TenantScope and names its project; the routes of
	// workflows and their runs are swept from another project in the tenancy sweep of the api.
	"workflows":          "P5 workflows",
	"workflow_endpoints": "P5 workflows",
	"workflow_versions":  "P5 workflows",
	// Read and written only with the workflow run they belong to, which the statement locks in its project.
	"workflow_run_steps":  "read and written only with its workflow run",
	"workflow_run_waits":  "read and written only with its workflow run",
	"workflow_run_pauses": "read and written only with its workflow run",
	"workflow_cleanups":   "read and written only with its workflow run",
	// Kept by triggers on events and read by the stored events limit, with the project of the send.
	"project_event_counts": "kept by triggers on events",

	// Written by the statements that create a wait and read by the timer leader,
	// which works across projects. No query lists them for a caller.
	"timers": "timer leader",
}

// isolationNoPolicy is the project tables row level security does not guard:
// the scope in each statement is all that separates projects there. Any session
// reads them, whatever it set. A new table needs a policy, not an entry here.
var isolationNoPolicy = map[string]string{
	// A device code is created before any project exists and read by its two
	// secret codes. Whoever enters the user code in a project they administer
	// approves it, in the same transaction that creates the key, so no project
	// can be named until that approval and no platform scope may cover it.
	"cli_device_codes": "created before a project exists, approved from any project by its user code",
}

func isolationProjectTables(t *testing.T, ctx context.Context) []string {
	t.Helper()
	rows, err := testDB.Pool.Query(ctx, `
		SELECT c.relname
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_attribute a ON a.attrelid = c.oid AND a.attname = 'project_id' AND NOT a.attisdropped
		WHERE n.nspname = 'public' AND c.relkind IN ('r', 'p') AND NOT c.relispartition
		ORDER BY c.relname`)
	require.NoError(t, err)
	defer rows.Close()
	var tables []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		tables = append(tables, name)
	}
	require.NoError(t, rows.Err())
	return tables
}

func TestProjectIsolationHarness(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	// A role that bypasses row level security proves the statements filter on
	// their own.
	var bypassesPolicies bool
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = current_user`).Scan(&bypassesPolicies))
	require.True(t, bypassesPolicies, "the harness must run without row level security underneath")

	tables := isolationProjectTables(t, ctx)
	require.NotEmpty(t, tables)

	for _, table := range tables {
		_, scoped := isolationScoped[table]
		_, excepted := isolationUnscoped[table]
		assert.NotEqual(t, scoped, excepted, "table %s must be in exactly one of isolationScoped and isolationUnscoped", table)
	}
	for _, table := range slices.Sorted(maps.Keys(isolationScoped)) {
		assert.Contains(t, tables, table, "scoped table is not in the schema")
	}
	t.Log("tables not scoped yet:")
	for _, table := range slices.Sorted(maps.Keys(isolationUnscoped)) {
		assert.Contains(t, tables, table, "exception for a table that is not in the schema")
		t.Logf("  %s (%s)", table, isolationUnscoped[table])
	}

	t.Run("DB-025 every project table is guarded by a scope", func(t *testing.T) {
		rows, err := testDB.Pool.Query(ctx, `
			SELECT c.relname,
			       c.relrowsecurity AND c.relforcerowsecurity,
			       COALESCE((SELECT string_agg(concat_ws(' ', p.qual, p.with_check), ' ')
			                 FROM pg_policies p WHERE p.schemaname = 'public' AND p.tablename = c.relname), '')
			FROM pg_class c
			WHERE c.relnamespace = 'public'::regnamespace AND c.relname = ANY($1)`, tables)
		require.NoError(t, err)
		defer rows.Close()
		for rows.Next() {
			var table, policies string
			var forced bool
			require.NoError(t, rows.Scan(&table, &forced, &policies))
			if _, ok := isolationNoPolicy[table]; ok {
				assert.False(t, forced, "%s has a policy now: drop its exception", table)
				continue
			}
			assert.True(t, forced, "%s: row level security is not forced", table)
			assert.Contains(t, policies, "rls_platform()", "%s: policy", table)
			// A policy that reads a setting itself could treat an unset or
			// empty project as every project.
			assert.NotContains(t, policies, "current_setting", "%s: policy", table)
		}
		require.NoError(t, rows.Err())
	})

	for _, table := range slices.Sorted(maps.Keys(isolationScoped)) {
		owner, other := scopedProject(newID()), scopedProject(newID())
		row := isolationScoped[table](t, ctx, q, owner)
		before := isolationSnapshot(t, ctx, table, row)

		if _, ok := isolationNoPolicy[table]; !ok {
			t.Run("DB-025 a session with no scope sees no row: "+table, func(t *testing.T) {
				query := `SELECT count(*) FROM ` + table + ` x WHERE ` + row.where
				assert.Zero(t, countAsProject(t, ctx, testDB.Pool, "", query, row.args...))
				assert.Equal(t, 1, countAsProject(t, ctx, testDB.Pool, owner.ProjectID(), query, row.args...),
					"the owner must see the row, or the check proves nothing")
			})
		}

		if row.get != nil {
			t.Run("DB-002 get from another project: "+table, func(t *testing.T) {
				seen, err := row.get(ctx, other)
				require.NoError(t, err)
				assert.False(t, seen)
				seen, err = row.get(ctx, owner)
				require.NoError(t, err)
				assert.True(t, seen, "the owner must still see the row, or the check proves nothing")
			})
		}
		if row.list != nil {
			t.Run("DB-002 list from another project: "+table, func(t *testing.T) {
				seen, err := row.list(ctx, other)
				require.NoError(t, err)
				assert.False(t, seen)
				seen, err = row.list(ctx, owner)
				require.NoError(t, err)
				assert.True(t, seen, "the owner must still list the row, or the check proves nothing")
			})
		}
		if row.update != nil {
			t.Run("DB-008 update from another project: "+table, func(t *testing.T) {
				// An upsert that conflicts with a row of another project changes
				// nothing as the owner role, and is refused by the policy as the
				// application role. Either way the row is untouched.
				if err := row.update(ctx, other); err != nil {
					var pgErr *pgconn.PgError
					require.ErrorAs(t, err, &pgErr)
					require.Equal(t, "42501", pgErr.Code, pgErr.Message)
				}
				assert.Equal(t, before, isolationSnapshot(t, ctx, table, row))
			})
		}
		if row.remove != nil {
			t.Run("DB-009 delete from another project: "+table, func(t *testing.T) {
				require.NoError(t, row.remove(ctx, other))
				assert.Equal(t, before, isolationSnapshot(t, ctx, table, row))
			})
		}
	}
}

func isolationSnapshot(t *testing.T, ctx context.Context, table string, row isolationRow) string {
	t.Helper()
	var snapshot string
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT to_jsonb(x)::text FROM `+table+` x WHERE `+row.where, row.args...).Scan(&snapshot))
	return snapshot
}

// isolationSeen turns a lookup into "was the row visible": not found is the
// expected answer for a foreign scope and any other error fails the test.
func isolationSeen(err, notFound error) (bool, error) {
	if errors.Is(err, notFound) {
		return false, nil
	}
	return err == nil, err
}

// isolationRefused accepts the not found answer of a refused write. Success
// would mean a statement matched a foreign row.
func isolationRefused(err, notFound error) error {
	if errors.Is(err, notFound) {
		return nil
	}
	if err == nil {
		return errors.New("write from another project succeeded")
	}
	return err
}

func isolationEnvironment(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	env := &domain.Environment{Name: "isolated", Slug: "isolated-" + newID()}
	require.NoError(t, q.CreateEnvironment(ctx, owner, env))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetEnvironment(ctx, scope, env.ID)
			return isolationSeen(err, store.ErrEnvironmentNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListEnvironments(ctx, scope, 10, nil)
			return slices.ContainsFunc(listed, func(e domain.Environment) bool { return e.ID == env.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			err := q.UpdateEnvironment(ctx, scope, &domain.Environment{ID: env.ID, Name: "taken", Slug: "taken"})
			return isolationRefused(err, store.ErrEnvironmentNotFound)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.DeleteEnvironment(ctx, scope, env.ID), store.ErrEnvironmentNotFound)
		},
		where: `id = $1`,
		args:  []any{env.ID},
	}
}

// isolationProjectRoleRow creates a custom role in the owner's project.
func isolationProjectRoleRow(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) *domain.ProjectRole {
	t.Helper()
	role := &domain.ProjectRole{ProjectID: owner.ProjectID(), Name: "isolated-" + newID(), Permissions: []string{domain.PermissionJobsRead}}
	require.NoError(t, q.CreateProjectRole(ctx, role))
	return role
}

func isolationAPIKey(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	key := &domain.APIKey{
		ProjectID: owner.ProjectID(), Name: "isolated", KeyHash: newID(), KeyPrefix: "strait_abcde",
		Scopes: []string{domain.PermissionJobsRead},
	}
	require.NoError(t, q.CreateAPIKey(ctx, key))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetAPIKeyByID(ctx, scope, key.ID)
			return isolationSeen(err, store.ErrAPIKeyNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListAPIKeysByProjectScoped(ctx, scope, 10, nil)
			return slices.ContainsFunc(listed, func(k domain.APIKey) bool { return k.ID == key.ID }), err
		},
		// Revoking is the one change a caller makes to a key.
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.RevokeAPIKey(ctx, scope, key.ID), store.ErrAPIKeyNotFound)
		},
		where: `id = $1`,
		args:  []any{key.ID},
	}
}

func isolationSupportGrant(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	grant := &domain.SupportGrant{Name: "isolated", KeyHash: newID(), KeyPrefix: "strait_support_abcde", CreatedBy: "admin"}
	require.NoError(t, q.CreateSupportGrant(ctx, owner, grant, time.Hour))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			// No route reads one grant. Recording a read of it is what a scope can do with its id.
			err := q.RecordSupportRead(ctx, scope, grant.ID, domain.AuditEvent{
				ActorID: "a", ActorType: "support_grant", Action: domain.AuditActionSupportBundleRead, ResourceType: "run", ResourceID: newID(),
			})
			return isolationSeen(err, store.ErrSupportGrantNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListSupportGrants(ctx, scope, 10, nil)
			return slices.ContainsFunc(listed, func(g domain.SupportGrant) bool { return g.ID == grant.ID }), err
		},
		// Revoking is the one change a caller makes to a grant.
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.RevokeSupportGrant(ctx, scope, grant.ID), store.ErrSupportGrantNotFound)
		},
		where: `id = $1`,
		args:  []any{grant.ID},
	}
}

func isolationProjectRole(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	role := isolationProjectRoleRow(t, ctx, q, owner)
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetProjectRole(ctx, scope, role.ID)
			return isolationSeen(err, store.ErrRoleNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListProjectRolesScoped(ctx, scopedProject(scope.ProjectID()), 10, nil)
			return slices.ContainsFunc(listed, func(r domain.ProjectRole) bool { return r.ID == role.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			taken := &domain.ProjectRole{ID: role.ID, ProjectID: scope.ProjectID(), Name: "taken", Permissions: []string{domain.PermissionAll}}
			return isolationRefused(q.UpdateProjectRole(ctx, scope, taken), store.ErrRoleNotFound)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.DeleteProjectRole(ctx, scope, role.ID), store.ErrRoleNotFound)
		},
		where: `id = $1`,
		args:  []any{role.ID},
	}
}

func isolationMemberRole(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	role := isolationProjectRoleRow(t, ctx, q, owner)
	userID := "user-" + newID()
	require.NoError(t, q.AssignMemberRole(ctx, &domain.ProjectMemberRole{ProjectID: owner.ProjectID(), UserID: userID, RoleID: role.ID}))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			held, err := q.GetUserPermissionsScoped(ctx, scopedProject(scope.ProjectID()), userID)
			return len(held) > 0, err
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListProjectMembersScoped(ctx, scopedProject(scope.ProjectID()), 10, nil)
			return slices.ContainsFunc(listed, func(m domain.ProjectMemberRole) bool { return m.UserID == userID }), err
		},
		// Another project cannot hand out this project's role.
		update: func(ctx context.Context, scope store.ProjectScope) error {
			err := q.AssignMemberRole(ctx, &domain.ProjectMemberRole{ProjectID: scope.ProjectID(), UserID: userID, RoleID: role.ID})
			if scope.ProjectID() != owner.ProjectID() {
				return isolationRefused(err, store.ErrRoleNotFound)
			}
			return err
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.RemoveMemberRole(ctx, scope.ProjectID(), userID), store.ErrMemberNotFound)
		},
		where: `project_id = $1 AND user_id = $2`,
		args:  []any{owner.ProjectID(), userID},
	}
}

func isolationResourcePolicy(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	policy := &domain.ResourcePolicy{
		ProjectID: owner.ProjectID(), ResourceType: "job", ResourceID: newID(),
		UserID: "user-" + newID(), Actions: []string{domain.PermissionJobsRead},
	}
	require.NoError(t, q.CreateResourcePolicy(ctx, policy))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			actions, err := q.GetResourcePoliciesScoped(ctx, scopedProject(scope.ProjectID()), policy.ResourceType, policy.ResourceID, policy.UserID)
			return len(actions) > 0, err
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListResourcePoliciesScoped(ctx, scopedProject(scope.ProjectID()), policy.ResourceType, policy.ResourceID, 10, nil)
			return slices.ContainsFunc(listed, func(p domain.ResourcePolicy) bool { return p.ID == policy.ID }), err
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			_, _, err := q.DeleteResourcePolicy(ctx, scope.ProjectID(), policy.ID)
			return isolationRefused(err, store.ErrResourcePolicyNotFound)
		},
		where: `id = $1`,
		args:  []any{policy.ID},
	}
}

func isolationTagPolicy(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	policy := &domain.TagPolicy{
		ProjectID: owner.ProjectID(), ResourceType: "job", UserID: "user-" + newID(),
		TagKey: "team", TagValue: "isolated", Actions: []string{domain.PermissionJobsRead},
	}
	require.NoError(t, q.CreateTagPolicy(ctx, policy))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			actions, err := q.GetTagPolicyActionsScoped(ctx, scopedProject(scope.ProjectID()), policy.ResourceType, policy.UserID, map[string]string{"team": "isolated"})
			return len(actions) > 0, err
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListTagPoliciesScoped(ctx, scopedProject(scope.ProjectID()), policy.ResourceType, policy.UserID, 10, nil)
			return slices.ContainsFunc(listed, func(p domain.TagPolicy) bool { return p.ID == policy.ID }), err
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			_, _, err := q.DeleteTagPolicy(ctx, scope.ProjectID(), policy.ID)
			return isolationRefused(err, store.ErrTagPolicyNotFound)
		},
		where: `id = $1`,
		args:  []any{policy.ID},
	}
}

func isolationOIDCClaimMapping(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	role := isolationProjectRoleRow(t, ctx, q, owner)
	mapping := &domain.OIDCClaimMapping{ClaimName: "azp", ClaimValue: "isolated", RoleID: role.ID}
	require.NoError(t, q.CreateOIDCClaimMapping(ctx, owner, mapping))
	return isolationRow{
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListOIDCClaimMappings(ctx, scope)
			return slices.ContainsFunc(listed, func(m domain.OIDCClaimMapping) bool { return m.ID == mapping.ID }), err
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.DeleteOIDCClaimMapping(ctx, scope, mapping.ID), store.ErrOIDCMappingNotFound)
		},
		where: `id = $1`,
		args:  []any{mapping.ID},
	}
}

func isolationJobGroup(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	group := &domain.JobGroup{Name: "isolated", Slug: "isolated-" + newID()}
	require.NoError(t, q.CreateJobGroup(ctx, owner, group))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetJobGroup(ctx, scope, group.ID)
			return isolationSeen(err, store.ErrJobGroupNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListJobGroups(ctx, scope, 10, nil)
			return slices.ContainsFunc(listed, func(g domain.JobGroup) bool { return g.ID == group.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			err := q.UpdateJobGroup(ctx, scope, &domain.JobGroup{ID: group.ID, Name: "taken", Slug: "taken"})
			return isolationRefused(err, store.ErrJobGroupNotFound)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.DeleteJobGroup(ctx, scope, group.ID), store.ErrJobGroupNotFound)
		},
		where: `id = $1`,
		args:  []any{group.ID},
	}
}

// Job memory is keyed by project and job, so a write from another project that
// names the same job makes its own row.
func isolationJobMemory(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	job := mustCreateJob(t, ctx, q, owner.ProjectID())
	memory := domain.JobMemory{
		JobID: job.ID, ProjectID: owner.ProjectID(), MemoryKey: "isolated",
		Value: json.RawMessage(`"mine"`), SizeBytes: 6,
	}
	require.NoError(t, q.UpsertJobMemory(ctx, owner, &memory))
	owned := func(m domain.JobMemory) bool { return m.ID == memory.ID }
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			got, err := q.GetJobMemory(ctx, scope, job.ID, memory.MemoryKey)
			return got != nil && owned(*got), err
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListJobMemory(ctx, scope, job.ID)
			if err != nil {
				return false, err
			}
			size, err := q.SumJobMemorySizeBytes(ctx, scope, job.ID)
			return slices.ContainsFunc(listed, owned) || size != 0, err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			claimed := memory
			claimed.Value = json.RawMessage(`"taken"`)
			if err := isolationRefused(q.UpsertJobMemory(ctx, scope, &claimed), store.ErrScopeMismatch); err != nil {
				return err
			}
			claimed.ProjectID = scope.ProjectID()
			return q.UpsertJobMemoryWithQuota(ctx, scope, &claimed, 100, 100)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return q.DeleteJobMemory(ctx, scope, job.ID, memory.MemoryKey)
		},
		where: `id = $1`,
		args:  []any{memory.ID},
	}
}

// The token bucket has one statement, which takes tokens from the bucket of the
// project it is given. Another project's admission fills its own bucket.
func isolationProjectRateLimit(t *testing.T, ctx context.Context, _ *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	buckets := queue.NewBackpressure(testDB.Pool, queue.BackpressureConfig{
		DefaultMaxTokens: 10, DefaultRefillPerSec: 1, LocalLeaseSize: 1,
	}, true)
	require.NoError(t, buckets.TryConsume(ctx, owner.ProjectID()))
	return isolationRow{
		update: func(ctx context.Context, scope store.ProjectScope) error {
			return buckets.TryConsumeN(ctx, scope.ProjectID(), 3)
		},
		where: `project_id = $1`,
		args:  []any{owner.ProjectID()},
	}
}

// Idempotency keys have no get or list: acquiring is the only read, and under
// another project it claims a separate row.
func isolationIdempotencyKey(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	key := "isolated-" + newID()
	status, _, _, _, err := q.TryAcquireIdempotencyKey(ctx, owner, key, "", time.Hour)
	require.NoError(t, err)
	require.Equal(t, store.IdempotencyAcquired, status)
	return isolationRow{
		update: func(ctx context.Context, scope store.ProjectScope) error {
			return q.CompleteIdempotencyKey(ctx, scope, key, http.StatusTeapot, nil, nil)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			deleted, err := q.DeleteIdempotencyKey(ctx, scope, key)
			if err == nil && deleted != 0 {
				return errors.New("delete from another project removed a row")
			}
			return err
		},
		where: `project_id = $1 AND key = $2`,
		args:  []any{owner.ProjectID(), key},
	}
}

func isolationPipelineDeadLetter(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	var id string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		INSERT INTO pipeline_dead_letters (project_id, kind, subject_id, attempts, last_error)
		VALUES ($1, 'sleep', $2, 11, 'failed') RETURNING id::text`, owner.ProjectID(), newID()).Scan(&id))
	return isolationRow{
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListPipelineDeadLetters(ctx, scope, 10, nil)
			return slices.ContainsFunc(listed, func(l domain.PipelineDeadLetter) bool { return l.ID == id }), err
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			_, err := q.ReplayPipelineDeadLetter(ctx, scope, id)
			return isolationRefused(err, store.ErrPipelineDeadLetterNotFound)
		},
		where: `id = $1`,
		args:  []any{id},
	}
}

func isolationSecret(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	secret := &domain.JobSecret{SecretKey: "ISOLATED", Value: domain.NewSecretValue([]byte("value"))}
	require.NoError(t, q.CreateJobSecret(ctx, owner, secret))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetJobSecret(ctx, scope, secret.ID)
			return isolationSeen(err, store.ErrJobSecretNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListJobSecrets(ctx, scope, "", "", 10, nil)
			return slices.ContainsFunc(listed, func(s domain.JobSecret) bool { return s.ID == secret.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			_, err := q.UpdateJobSecretValue(ctx, scope, secret.ID, crypto.NewSecret([]byte("taken")))
			return isolationRefused(err, store.ErrJobSecretNotFound)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.DeleteJobSecret(ctx, scope, secret.ID), store.ErrJobSecretNotFound)
		},
		where: `id = $1`,
		args:  []any{secret.ID},
	}
}

func isolationConnection(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	env := &domain.Environment{Name: "connected", Slug: "connected-" + newID()}
	require.NoError(t, q.CreateEnvironment(ctx, owner, env))
	environment, err := store.NewScope(owner.ProjectID(), env.ID)
	require.NoError(t, err)
	connection := &domain.Connection{Provider: "github", ExternalAccountID: newID()}
	require.NoError(t, q.CreateConnection(ctx, environment, connection, crypto.NewSecret([]byte("token"))))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetConnection(ctx, scope, connection.ID)
			return isolationSeen(err, store.ErrConnectionNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListConnections(ctx, scope, 10, nil)
			return slices.ContainsFunc(listed, func(c domain.Connection) bool { return c.ID == connection.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.ExpireConnection(ctx, scope, connection.ID), store.ErrConnectionNotFound)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.RevokeConnection(ctx, scope, connection.ID), store.ErrConnectionNotFound)
		},
		where: `id = $1`,
		args:  []any{connection.ID},
	}
}

// Settings have one row per project, so a write from another project lands in
// that project's own row and a read there never shows the owner's values.
func isolationProjectSettings(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	description := "isolated-" + newID()
	require.NoError(t, q.UpdateProjectSettings(ctx, owner, domain.ProjectSettingsPatch{
		Preferences: &domain.ProjectPreferences{Description: description},
	}))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			settings, err := q.GetProjectSettings(ctx, scope)
			return settings.Preferences.Description == description, err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			days := 1
			return q.UpdateProjectSettings(ctx, scope, domain.ProjectSettingsPatch{RetentionRunsDays: &days})
		},
		where: `project_id = $1`,
		args:  []any{owner.ProjectID()},
	}
}

// isolationRecord appends one entry to the owner's chain and returns a store
// that can sign.
func isolationRecord(t *testing.T, ctx context.Context, owner store.ProjectScope) (*store.Queries, string) {
	t.Helper()
	q := mustStore(t)
	key, err := store.DeriveAuditSigningKey("isolation-harness")
	require.NoError(t, err)
	q.SetAuditSigningKey(key)
	return q, insertTestChain(ctx, t, q, owner.ProjectID(), 1)[0]
}

func isolationRecordEntry(t *testing.T, ctx context.Context, _ *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	q, id := isolationRecord(t, ctx, owner)
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetAuditEvent(ctx, scope.ProjectID(), id)
			return isolationSeen(err, store.ErrAuditEventNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListAuditEventsScoped(ctx, scopedProject(scope.ProjectID()), "", "", "", 10, nil, nil, nil, true)
			return slices.ContainsFunc(listed, func(e domain.AuditEvent) bool { return e.ID == id }), err
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			chain, err := store.ProjectRecordChain(ctx, scope)
			if err != nil {
				return err
			}
			_, err = q.TrimRecordChain(ctx, chain, time.Now().Add(time.Hour))
			return err
		},
		where: `id = $1`,
		args:  []any{id},
	}
}

// An append under another project moves that project's head only.
func isolationRecordHead(t *testing.T, ctx context.Context, _ *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	q, _ := isolationRecord(t, ctx, owner)
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			head, err := q.GetRecordHead(ctx, scope)
			return head.Seq > 0, err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			return q.AppendAuditEvents(ctx, &domain.AuditEvent{
				ProjectID: scope.ProjectID(), Action: domain.AuditActionJobCreated, ResourceType: "job",
			})
		},
		where: `project_id = $1`,
		args:  []any{owner.ProjectID()},
	}
}

func isolationRecordCheckpoint(t *testing.T, ctx context.Context, _ *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	q, _ := isolationRecord(t, ctx, owner)
	verified, err := q.VerifyAuditChainIncremental(ctx, owner.ProjectID())
	require.NoError(t, err)
	require.True(t, verified.Valid, verified.Error)
	return isolationRow{
		update: func(ctx context.Context, scope store.ProjectScope) error {
			_, err := q.VerifyAuditChainIncremental(ctx, scope.ProjectID())
			return err
		},
		where: `project_id = $1`,
		args:  []any{owner.ProjectID()},
	}
}

func isolationRun(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	job := mustCreateJob(t, ctx, q, owner.ProjectID())
	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: owner.ProjectID()}
	require.NoError(t, q.CreateRun(ctx, run))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetRunScoped(ctx, scope, run.ID)
			return isolationSeen(err, store.ErrRunNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListRunsScoped(ctx, scope, 10, nil)
			return slices.ContainsFunc(listed, func(r domain.JobRun) bool { return r.ID == run.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			err := q.UpdateRunStatusScoped(ctx, scope, run.ID, domain.RunStateQueued, domain.RunStateCanceled, nil)
			return isolationRefused(err, store.ErrRunNotFound)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			_, err := q.BulkCancelRunsScoped(ctx, scope, []string{run.ID}, time.Now(), "isolation")
			return isolationRefused(err, store.ErrRunNotFound)
		},
		where: `id = $1`,
		args:  []any{run.ID},
	}
}

func isolationTriggerKey(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	job := mustCreateJob(t, ctx, q, owner.ProjectID())
	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: owner.ProjectID(), IdempotencyKey: "isolation-" + newID()}
	mustCreateKeyedRun(t, ctx, q, run)
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			runID, err := q.TriggerKeyRunID(ctx, scope, store.TriggerKeyJob, job.ID, run.IdempotencyKey)
			return runID == run.ID, err
		},
		where: `run_id = $1`,
		args:  []any{run.ID},
	}
}

// isolationEnqueueOutbox has no operation: no statement of the store reads or
// writes the table for a caller. Its row still proves the policy.
func isolationEnqueueOutbox(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	job := mustCreateJob(t, ctx, q, owner.ProjectID())
	id := newID()
	writeConsumedOutboxRow(t, ctx, owner.ProjectID(), job.ID, id, time.Now(), "isolation")
	return isolationRow{where: `id = $1`, args: []any{id}}
}

func isolationEventSource(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	source := &domain.EventSource{ProjectID: owner.ProjectID(), Name: "isolated-" + newID(), Enabled: true}
	require.NoError(t, q.CreateEventSource(ctx, source))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetEventSourceScoped(ctx, scope, source.ID)
			return isolationSeen(err, store.ErrEventSourceNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListEventSourcesScoped(ctx, scope)
			return slices.ContainsFunc(listed, func(s domain.EventSource) bool { return s.ID == source.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			err := q.UpdateEventSource(ctx, source.ID, scope.ProjectID(), map[string]any{"description": "taken"})
			return isolationRefused(err, store.ErrEventSourceNotFound)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.DeleteEventSource(ctx, source.ID, scope.ProjectID()), store.ErrEventSourceNotFound)
		},
		where: `id = $1`,
		args:  []any{source.ID},
	}
}

func isolationInboundEvent(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	event := &domain.InboundEvent{SourceID: newID(), DedupeKey: "isolated-" + newID()}
	_, err := q.AcceptEvent(ctx, owner, event, time.Hour)
	require.NoError(t, err)
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetInboundEvent(ctx, scope, event.ID)
			return isolationSeen(err, store.ErrInboundEventNotFound)
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			err := q.SetEventOutcomes(ctx, scope, event.ID, []domain.InboundEventOutcome{{TargetType: "job", Result: domain.InboundEventFailed}})
			return isolationRefused(err, store.ErrInboundEventNotFound)
		},
		where: `id = $1`,
		args:  []any{event.ID},
	}
}

func isolationJob(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	job := mustCreateJob(t, ctx, q, owner.ProjectID())
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetJobBySlug(ctx, scope, job.Slug)
			return isolationSeen(err, store.ErrJobNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListJobs(ctx, scope, 10, nil)
			return slices.ContainsFunc(listed, func(j domain.Job) bool { return j.ID == job.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			stolen := *job
			stolen.Name = "taken"
			return isolationRefused(q.UpdateJob(ctx, scope, &stolen), store.ErrJobNotFound)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.DeleteJob(ctx, scope, job.ID), store.ErrJobNotFound)
		},
		where: `id = $1`,
		args:  []any{job.ID},
	}
}

func isolationJobVersion(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	job := mustCreateJob(t, ctx, q, owner.ProjectID())
	job.Name = "renamed"
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))
	versions, err := q.ListJobVersionsByJob(ctx, owner, job.ID, 10, nil)
	require.NoError(t, err)
	require.NotEmpty(t, versions)
	version := versions[0]
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetJobVersionByVersionID(ctx, scope, job.ID, version.VersionID)
			return isolationSeen(err, store.ErrJobVersionNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListJobVersionsByJob(ctx, scope, job.ID, 10, nil)
			return len(listed) > 0, err
		},
		where: `id = $1`,
		args:  []any{version.ID},
	}
}

func isolationCanary(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	wf := &domain.Pipeline{ID: newID(), ProjectID: owner.ProjectID(), Name: "isolated", Slug: "isolated-" + newID(), Enabled: true}
	require.NoError(t, q.CreatePipeline(ctx, wf))
	canary := &domain.CanaryDeployment{
		PipelineID: wf.ID, ProjectID: owner.ProjectID(),
		SourceVersion: 1, TargetVersion: 2, TrafficPct: 10, Status: "active",
	}
	require.NoError(t, q.CreateCanaryDeployment(ctx, canary))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetActiveCanaryDeployment(ctx, scope, wf.ID)
			return isolationSeen(err, store.ErrCanaryNotFound)
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.UpdateCanaryDeploymentTraffic(ctx, scope, wf.ID, 90), store.ErrCanaryNotFound)
		},
		remove: func(ctx context.Context, scope store.ProjectScope) error {
			return isolationRefused(q.CompleteCanaryDeployment(ctx, scope, wf.ID, "rolled_back"), store.ErrCanaryNotFound)
		},
		where: `id = $1`,
		args:  []any{canary.ID},
	}
}

func isolationBatchOperation(t *testing.T, ctx context.Context, q *store.Queries, owner store.ProjectScope) isolationRow {
	t.Helper()
	job := mustCreateJob(t, ctx, q, owner.ProjectID())
	op := &domain.BatchOperation{ID: newID(), ProjectID: owner.ProjectID(), JobID: job.ID, ItemCount: 3, CreatedBy: "isolation"}
	require.NoError(t, q.CreateBatchOperation(ctx, op))
	return isolationRow{
		get: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			_, err := q.GetBatchOperation(ctx, scope, op.ID)
			return isolationSeen(err, store.ErrBatchOperationNotFound)
		},
		list: func(ctx context.Context, scope store.ProjectScope) (bool, error) {
			listed, err := q.ListBatchOperations(ctx, scope, 10, nil)
			return slices.ContainsFunc(listed, func(o domain.BatchOperation) bool { return o.ID == op.ID }), err
		},
		update: func(ctx context.Context, scope store.ProjectScope) error {
			return q.FinalizeBatchOperation(ctx, scope, op.ID, 3)
		},
		where: `id = $1`,
		args:  []any{op.ID},
	}
}
