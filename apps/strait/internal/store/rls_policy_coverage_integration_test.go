//go:build integration

package store_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// rlsSeeds is the tenant tables, each with the insert that seeds it.
var rlsSeeds = testutil.TenantSeeds

func seedRLSProject(t *testing.T, ctx context.Context, projectID string) {
	t.Helper()
	require.NoError(t, testutil.SeedTenantRows(ctx, testDB.Pool, projectID))
}

// The seed list must name every protected table, so a new policy cannot arrive
// without a cross-project read check.
func TestRLSSeedsCoverEveryProtectedTable(t *testing.T) {
	ctx := context.Background()
	rows, err := testDB.Pool.Query(ctx, `
		SELECT relname FROM pg_class
		WHERE relnamespace = 'public'::regnamespace AND relrowsecurity AND NOT relispartition
		ORDER BY relname`)
	require.NoError(t, err)
	defer rows.Close()
	var protected []string
	for rows.Next() {
		var table string
		require.NoError(t, rows.Scan(&table))
		protected = append(protected, table)
	}
	require.NoError(t, rows.Err())

	seeded := make([]string, 0, len(rlsSeeds))
	for _, seed := range rlsSeeds {
		seeded = append(seeded, seed.Table)
	}
	slices.Sort(seeded)
	assert.Equal(t, protected, seeded)
}

// Every tenant policy shows a project its own row and no other, shows every row
// only to the platform scope, and shows nothing to a session that has neither: an
// empty project, a value that is not a uuid, the nil uuid, or no setting at all.
func TestRLSEveryPolicyIsolatesProjects(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	tables := make([]string, 0, len(rlsSeeds))
	for _, seed := range rlsSeeds {
		tables = append(tables, seed.Table)
	}
	// Some of these tables have no foreign key for the cleanup to cascade along.
	_, err := testDB.Pool.Exec(ctx, "TRUNCATE "+strings.Join(tables, ", ")+" CASCADE")
	require.NoError(t, err)

	projA := uuid.Must(uuid.NewV7()).String()
	projB := uuid.Must(uuid.NewV7()).String()
	visible := func(t *testing.T, projectID, table string) int {
		t.Helper()
		return countAsProject(t, ctx, testDB.Pool, projectID, "SELECT count(*) FROM "+table)
	}

	// With only A's rows present, what A sees is A's and B sees none of it.
	seedRLSProject(t, ctx, projA)
	for _, table := range tables {
		assert.Equal(t, 1, visible(t, projA, table), "%s: owner", table)
		assert.Equal(t, 0, visible(t, projB, table), "%s: other project", table)
	}

	seedRLSProject(t, ctx, projB)

	// A connection that never set the project reads the setting as NULL.
	fresh, err := pgx.ConnectConfig(ctx, testDB.Pool.Config().ConnConfig.Copy())
	require.NoError(t, err)
	t.Cleanup(func() { _ = fresh.Close(ctx) })
	_, err = fresh.Exec(ctx, "SET ROLE strait_app")
	require.NoError(t, err)

	for _, table := range tables {
		t.Run(table, func(t *testing.T) {
			assert.Equal(t, 1, visible(t, projA, table), "project A")
			assert.Equal(t, 1, visible(t, projB, table), "project B")
			assert.Equal(t, 0, visible(t, "", table), "empty setting")
			assert.Equal(t, 2, countAsPlatform(t, ctx, "", table), "platform scope")
			assert.Equal(t, 1, countAsPlatform(t, ctx, projA, table), "platform scope naming a project")
			assert.Equal(t, 0, visible(t, "not-a-uuid", table), "malformed setting")
			assert.Equal(t, 0, visible(t, uuid.Nil.String(), table), "nil uuid setting")

			var unset int
			require.NoError(t, fresh.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&unset))
			assert.Equal(t, 0, unset, "setting never set")
		})
	}
}

// countAsPlatform counts a table's rows in an application session that asked
// for the platform scope, naming projectID as well when it is not empty.
func countAsPlatform(t *testing.T, ctx context.Context, projectID, table string) int {
	t.Helper()
	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `SELECT set_config('app.platform_scope', 'on', true),
		set_config('app.current_project_id', $1, true)`, projectID)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "SET LOCAL ROLE strait_app")
	require.NoError(t, err)
	var count int
	require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM "+table).Scan(&count))
	return count
}

// A project cannot write a row for another project.
func TestRLSRejectsCrossProjectWrite(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	projA := uuid.Must(uuid.NewV7()).String()
	projB := uuid.Must(uuid.NewV7()).String()

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, "SELECT set_config('app.current_project_id', $1, true)", projA)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "SET LOCAL ROLE strait_app")
	require.NoError(t, err)

	_, err = tx.Exec(ctx, `INSERT INTO environments (project_id, name, slug) VALUES ($1, 'e', 'e')`, projB)
	require.ErrorContains(t, err, "row-level security")
}

// inAppSession runs fn in a transaction of the application role that holds the
// given scope, and rolls it back. A project names itself; platform asks for the
// platform scope with no project.
func inAppSession(t *testing.T, ctx context.Context, projectID string, platform bool, fn func(tx pgx.Tx)) {
	t.Helper()
	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	if platform {
		_, err = tx.Exec(ctx, "SELECT set_config('app.platform_scope', 'on', true)")
		require.NoError(t, err)
	}
	_, err = tx.Exec(ctx, "SELECT set_config('app.current_project_id', $1, true)", projectID)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "SET LOCAL ROLE strait_app")
	require.NoError(t, err)
	fn(tx)
}

// A project's session cannot write a row of another project, change or remove
// one, or change one of its own into another project's, and the platform scope
// reaches every row.
func TestRLSEveryPolicyBlocksCrossProjectWrites(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	tables := make([]string, 0, len(rlsSeeds))
	for _, seed := range rlsSeeds {
		tables = append(tables, seed.Table)
	}
	_, err := testDB.Pool.Exec(ctx, "TRUNCATE "+strings.Join(tables, ", ")+" CASCADE")
	require.NoError(t, err)

	owner := uuid.Must(uuid.NewV7()).String()
	other := uuid.Must(uuid.NewV7()).String()
	stranger := uuid.Must(uuid.NewV7()).String()
	seedRLSProject(t, ctx, owner)
	seedRLSProject(t, ctx, other)

	withProjectColumn := map[string]bool{}
	rows, err := testDB.Pool.Query(ctx, `SELECT table_name FROM information_schema.columns
		WHERE table_schema = 'public' AND column_name = 'project_id' AND is_generated = 'NEVER'`)
	require.NoError(t, err)
	for rows.Next() {
		var table string
		require.NoError(t, rows.Scan(&table))
		withProjectColumn[table] = true
	}
	require.NoError(t, rows.Err())

	for _, seed := range rlsSeeds {
		t.Run("DB-025 "+seed.Table, func(t *testing.T) {
			// A change that reaches rows touches exactly the rows the scope sees.
			// The Record and the tombstones are append-only for the application
			// role, so its privileges refuse a change before a policy could.
			change := "DELETE FROM " + seed.Table
			if withProjectColumn[seed.Table] {
				change = "UPDATE " + seed.Table + " SET project_id = project_id"
			}
			verb := strings.Fields(change)[0]
			var granted bool
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT has_table_privilege('strait_app', $1, $2)`, seed.Table, verb).Scan(&granted))
			// A trigger refuses every change of a version, whoever makes it.
			if granted && seed.Table != "pipeline_versions" {
				assertChangesOnlyVisibleRows(t, ctx, change, owner)
			}

			// A row for a project the session does not hold is refused.
			var insertable bool
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT has_table_privilege('strait_app', $1, 'INSERT')`, seed.Table).Scan(&insertable))
			if !insertable {
				return
			}
			inAppSession(t, ctx, owner, false, func(tx pgx.Tx) {
				_, err := tx.Exec(ctx, seed.SQL(stranger))
				require.Error(t, err)
				assert.ErrorContains(t, err, "row-level security")
			})
			inAppSession(t, ctx, "", false, func(tx pgx.Tx) {
				_, err := tx.Exec(ctx, seed.SQL(stranger))
				require.Error(t, err)
				assert.ErrorContains(t, err, "row-level security")
			})
		})
	}
}

func assertChangesOnlyVisibleRows(t *testing.T, ctx context.Context, change, owner string) {
	t.Helper()
	inAppSession(t, ctx, owner, false, func(tx pgx.Tx) {
		tag, err := tx.Exec(ctx, change)
		require.NoError(t, err)
		assert.EqualValues(t, 1, tag.RowsAffected(), "a project changes only its own row")
	})
	inAppSession(t, ctx, "", true, func(tx pgx.Tx) {
		tag, err := tx.Exec(ctx, change)
		require.NoError(t, err)
		assert.EqualValues(t, 2, tag.RowsAffected(), "the platform scope changes every row")
	})
	inAppSession(t, ctx, "", false, func(tx pgx.Tx) {
		tag, err := tx.Exec(ctx, change)
		require.NoError(t, err)
		assert.Zero(t, tag.RowsAffected(), "a session with no scope changes nothing")
	})
}

// An organization's budget has no project. Each project of the organization
// reads it, because it applies to their runs; no project writes it, and no
// project of another organization sees it.
func TestRLSOrganizationBudgetsReachTheirProjects(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	_, err := testDB.Pool.Exec(ctx, "TRUNCATE cost_budgets CASCADE")
	require.NoError(t, err)

	orgs := map[string]string{}
	for _, name := range []string{"a", "b"} {
		var id string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`INSERT INTO organizations (external_ref) VALUES ($1) RETURNING id::text`, "rls-org-"+name+"-"+uuid.NewString()).Scan(&id))
		orgs[name] = id
	}
	project := func(org string) string {
		id := uuid.Must(uuid.NewV7()).String()
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO projects (id, org_id) VALUES ($1, $2)`, id, orgs[org])
		require.NoError(t, err)
		return id
	}
	first, second, foreign := project("a"), project("a"), project("b")
	_, err = testDB.Pool.Exec(ctx, `INSERT INTO cost_budgets (org_id, scope_kind, period, limit_microusd, on_breach)
		VALUES ($1, 'organization', 'day', 1, 'warn')`, orgs["a"])
	require.NoError(t, err)

	read := func(projectID string, platform bool) int {
		var n int
		inAppSession(t, ctx, projectID, platform, func(tx pgx.Tx) {
			require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM cost_budgets").Scan(&n))
		})
		return n
	}
	assert.Equal(t, 1, read(first, false), "a project of the organization")
	assert.Equal(t, 1, read(second, false), "another project of the organization")
	assert.Zero(t, read(foreign, false), "a project of another organization")
	assert.Zero(t, read("", false), "a session with no scope")
	assert.Equal(t, 1, read("", true), "the platform scope")

	// A project reads the organization's budget but cannot change it: the check
	// on what an update writes asks that the row belong to the project.
	inAppSession(t, ctx, first, false, func(tx pgx.Tx) {
		_, err := tx.Exec(ctx, "UPDATE cost_budgets SET limit_microusd = 2")
		assert.ErrorContains(t, err, "row-level security")
	})
	inAppSession(t, ctx, first, false, func(tx pgx.Tx) {
		_, err := tx.Exec(ctx, `INSERT INTO cost_budgets (org_id, scope_kind, period, limit_microusd, on_breach)
			VALUES ($1, 'organization', 'month', 1, 'warn')`, orgs["a"])
		assert.ErrorContains(t, err, "row-level security")
	})
}
