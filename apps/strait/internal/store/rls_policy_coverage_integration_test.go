//go:build integration

package store_test

import (
	"context"
	"slices"
	"strings"
	"testing"

	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
