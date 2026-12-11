//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestCreateEnvironment(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	mustClean(t, ctx)

	env := &domain.Environment{
		ProjectID: testutil.ID("proj-create-env-" + newID()),
		Name:      "Production",
		Slug:      "production",
		Variables: map[string]string{"DB_HOST": "db.prod", "LOG_LEVEL": "info"},
	}
	require.NoError(t, q.CreateEnvironment(ctx,
		scopedProject(env.ProjectID), env))
	require.NotEmpty(t, env.ID)
	require.False(t, env.CreatedAt.
		IsZero())
	require.False(t, env.UpdatedAt.
		IsZero())

	// Round-trip.
	got, err := q.GetEnvironment(ctx, scopedProject(env.ProjectID), env.ID)
	require.NoError(t, err)
	require.Equal(t, env.ID,

		got.ID)
	require.Equal(t, env.ProjectID,

		got.
			ProjectID,
	)
	require.Equal(t, env.Name,

		got.Name,
	)
	require.Equal(t, env.Slug,

		got.Slug,
	)
	require.Empty(t, got.
		ParentID,
	)
	require.False(t, got.IsStandard)
	require.ElementsMatch(t, []string{"DB_HOST", "LOG_LEVEL"}, got.VariableKeys)
	require.Nil(t, got.Variables, "a default read carries no values")
	opened, err := q.GetResolvedEnvironmentVariables(ctx, scopedProject(env.ProjectID), env.ID)
	require.NoError(t, err)
	require.Equal(t, env.Variables, opened)
}

func TestCreateEnvironment_WithParent(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-env-parent-" + newID())
	parent := &domain.Environment{ProjectID: projectID, Name: "Base", Slug: "base"}
	require.NoError(t, q.CreateEnvironment(ctx,
		scopedProject(parent.ProjectID), parent))

	child := &domain.Environment{
		ProjectID: projectID,
		Name:      "Child",
		Slug:      "child",
		ParentID:  parent.ID,
	}
	require.NoError(t, q.CreateEnvironment(ctx,
		scopedProject(child.ProjectID), child))

	got, err := q.GetEnvironment(ctx, scopedProject(projectID), child.ID)
	require.NoError(t, err)
	require.Equal(t, parent.
		ID, got.ParentID,
	)
}

func TestGetEnvironment_NotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, err := q.GetEnvironment(ctx, scopedProject(testutil.ID("proj-missing")), newID())
	require.ErrorIs(t, err, store.
		ErrEnvironmentNotFound)
}

func TestListEnvironments(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-list-envs-" + newID())

	for i := range 3 {
		env := &domain.Environment{
			ProjectID: projectID,
			Name:      "env-" + strconv.Itoa(i),
			Slug:      "env-slug-" + newID(),
		}
		require.NoError(t, q.CreateEnvironment(ctx,
			scopedProject(env.ProjectID), env))
	}

	envs, err := q.ListEnvironments(ctx, scopedProject(projectID), 100, nil)
	require.NoError(t, err)
	require.Len(t, envs, 3)

	for i := 1; i < len(envs); i++ {
		require.False(t, envs[i-
			1].CreatedAt.
			Before(
				envs[i].CreatedAt,
			))
	}

	// Cursor pagination.
	page1, err := q.ListEnvironments(ctx, scopedProject(projectID), 2, nil)
	require.NoError(t, err)
	require.Len(t, page1, 2)

	cursor := page1[1].CreatedAt
	page2, err := q.ListEnvironments(ctx, scopedProject(projectID), 2, &domain.PageCursor{CreatedAt: cursor})
	require.NoError(t, err)
	require.Len(t, page2, 1)

	// Empty project.
	empty, err := q.ListEnvironments(ctx, scopedProject(testutil.ID("proj-envs-empty-"+newID())), 100, nil)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestUpdateEnvironment(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	mustClean(t, ctx)

	projectID := testutil.ID("proj-update-env-" + newID())
	env := &domain.Environment{
		ProjectID: projectID,
		Name:      "Original",
		Slug:      "original",
		Variables: map[string]string{"A": "1"},
	}
	require.NoError(t, q.CreateEnvironment(ctx,
		scopedProject(env.ProjectID), env))

	origUpdatedAt := env.UpdatedAt

	env.Name = "Updated"
	env.Slug = "updated"
	env.Variables = map[string]string{"A": "2", "B": "3"}
	require.NoError(t, q.UpdateEnvironment(ctx,
		scopedProject(env.ProjectID), env))
	require.True(t, env.UpdatedAt.
		After(origUpdatedAt))

	got, err := q.GetEnvironment(ctx, scopedProject(env.ProjectID), env.ID)
	require.NoError(t, err)
	require.Equal(t, "Updated",

		got.Name,
	)
	require.Equal(t, "updated",

		got.Slug,
	)
	require.ElementsMatch(t, []string{"A", "B"}, got.VariableKeys)
	opened, err := q.GetResolvedEnvironmentVariables(ctx, scopedProject(env.ProjectID), env.ID)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"A": "2", "B": "3"}, opened)
}

func TestEnvironmentVariablesRequireEncryptionKey(t *testing.T) {
	ctx := context.Background()
	unsealed := store.New(testDB.Pool)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-env-require-encryption-" + newID())
	env := &domain.Environment{
		ProjectID: projectID,
		Name:      "Secrets",
		Slug:      "secrets",
		Variables: map[string]string{"API_TOKEN": "plaintext-must-not-persist"},
	}
	require.ErrorIs(t, unsealed.CreateEnvironment(ctx, scopedProject(projectID), env), store.ErrSealerNotConfigured)
	var count int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM environments WHERE project_id = $1`, projectID).Scan(&count))
	require.Zero(t, count, "the environment is not left behind without its variables")

	empty := &domain.Environment{ProjectID: projectID, Name: "Empty", Slug: "empty"}
	require.NoError(t, unsealed.CreateEnvironment(ctx, scopedProject(projectID), empty))
	empty.Variables = map[string]string{"API_TOKEN": "plaintext-must-not-persist"}
	require.ErrorIs(t, unsealed.UpdateEnvironment(ctx, scopedProject(projectID), empty), store.ErrSealerNotConfigured)
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM secrets WHERE project_id = $1`, projectID).Scan(&count))
	require.Zero(t, count)
}

func TestUpdateEnvironment_NotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	env := &domain.Environment{ID: newID(), ProjectID: testutil.ID("proj-missing"), Name: "ghost", Slug: "ghost"}
	if err := q.UpdateEnvironment(ctx, scopedProject(env.ProjectID), env); !errors.Is(err, store.ErrEnvironmentNotFound) {
		require.Failf(t, "test failure",

			"UpdateEnvironment(missing) error = %v, want ErrEnvironmentNotFound", err)
	}
}

func TestDeleteEnvironment(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	env := &domain.Environment{
		ProjectID: testutil.ID("proj-delete-env-" + newID()),
		Name:      "to-delete",
		Slug:      "to-delete",
	}
	require.NoError(t, q.CreateEnvironment(ctx,
		scopedProject(env.ProjectID), env))
	require.NoError(t, q.DeleteEnvironment(ctx, scopedProject(env.ProjectID), env.ID))

	_, err := q.GetEnvironment(ctx, scopedProject(env.ProjectID), env.ID)
	require.ErrorIs(t, err, store.
		ErrEnvironmentNotFound)
}

func TestDeleteEnvironment_NotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	if err := q.DeleteEnvironment(ctx, scopedProject(testutil.ID("proj-missing")), newID()); !errors.Is(err, store.ErrEnvironmentNotFound) {
		require.Failf(t, "test failure",

			"DeleteEnvironment(missing) error = %v, want ErrEnvironmentNotFound", err)
	}
}

func TestDeleteEnvironment_StandardProtected(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-env-std-protect-" + newID())
	_, err := q.ProvisionProject(ctx, &domain.Project{ID: projectID, OrgID: "org-" + newID(), Name: "P"}, nil)
	require.NoError(t, err)

	envs, err := q.ListEnvironments(ctx, scopedProject(projectID), 100, nil)
	require.NoError(t, err)
	require.NotEmpty(t, envs)

	// Deleting a standard environment should return ErrStandardEnvironment.
	if err := q.DeleteEnvironment(ctx, scopedProject(projectID), envs[0].ID); !errors.Is(err, store.ErrStandardEnvironment) {
		require.Failf(t, "test failure",

			"DeleteEnvironment(standard) error = %v, want ErrStandardEnvironment", err)
	}
}

func TestProvisionProjectStandardEnvironments(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	t.Run("PROJ-001 PROJ-022 a new project has each standard environment exactly once", func(t *testing.T) {
		project := &domain.Project{OrgID: "org-std-envs-" + newID(), Name: "P"}
		_, err := q.ProvisionProject(ctx, project, nil)
		require.NoError(t, err)

		envs, err := q.ListEnvironments(ctx, scopedProject(project.ID), 100, nil)
		require.NoError(t, err)

		got := make(map[string]int, len(envs))
		for _, env := range envs {
			got[env.Slug]++
			assert.True(t, env.IsStandard, env.Slug)
			assert.Equal(t, domain.StandardEnvironmentNames[env.Slug], env.Name)
		}
		want := make(map[string]int, len(domain.StandardEnvironmentSlugs))
		for _, slug := range domain.StandardEnvironmentSlugs {
			want[slug] = 1
		}
		assert.Equal(t, want, got)
	})
}

func TestGetResolvedEnvironmentVariables(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	mustClean(t, ctx)

	projectID := testutil.ID("proj-resolve-vars-" + newID())

	parent := &domain.Environment{
		ProjectID: projectID,
		Name:      "Parent",
		Slug:      "parent",
		Variables: map[string]string{"A": "1", "SHARED": "parent"},
	}
	require.NoError(t, q.CreateEnvironment(ctx,
		scopedProject(parent.ProjectID), parent))

	child := &domain.Environment{
		ProjectID: projectID,
		Name:      "Child",
		Slug:      "child",
		ParentID:  parent.ID,
		Variables: map[string]string{"B": "2", "SHARED": "child"},
	}
	require.NoError(t, q.CreateEnvironment(ctx,
		scopedProject(child.ProjectID), child))

	resolved, err := q.GetResolvedEnvironmentVariables(ctx, scopedProject(child.ProjectID), child.ID)
	require.NoError(t, err)

	want := map[string]string{"A": "1", "B": "2", "SHARED": "child"}
	require.Len(t, resolved,

		len(want))

	for k, v := range want {
		require.Equal(t, v, resolved[k])
	}

	// Root only.
	rootVars, err := q.GetResolvedEnvironmentVariables(ctx, scopedProject(parent.ProjectID), parent.ID)
	require.NoError(t, err)
	require.Len(t, rootVars,

		2)
}

func TestEnvironmentVariablesEncryptedWithoutPlaintextCopy(t *testing.T) {
	t.Run("PROJ-032 environment values are sealed with no plaintext copy", func(t *testing.T) {
		ctx := context.Background()
		q := mustStore(t)
		mustClean(t, ctx)

		env := &domain.Environment{
			ProjectID: testutil.ID("proj-env-encrypted-" + newID()),
			Name:      "Encrypted",
			Slug:      "encrypted",
			Variables: map[string]string{"API_TOKEN": "super-secret-token"},
		}
		require.NoError(t, q.CreateEnvironment(ctx, scopedProject(env.ProjectID), env))

		var row string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT s::text || encode(s.value_sealed, 'escape') FROM secrets s WHERE s.environment_id = $1`,
			env.ID).Scan(&row))
		require.NotContains(t, row, "super-secret-token")
		var plainColumns int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT COUNT(*) FROM information_schema.columns WHERE table_name = 'environments' AND column_name LIKE 'variables%'`,
		).Scan(&plainColumns))
		require.Zero(t, plainColumns)

		got, err := q.GetResolvedEnvironmentVariables(ctx, scopedProject(env.ProjectID), env.ID)
		require.NoError(t, err)
		require.Equal(t, "super-secret-token", got["API_TOKEN"])
	})
}

func TestEnvironmentVariablesDoNotFallbackToPlaintextOnDecryptFailure_PROJ033(t *testing.T) {
	t.Run("PROJ-032 PROJ-033 a stored value that is not sealed is refused", func(t *testing.T) {
		ctx := context.Background()
		q := mustStore(t)
		mustClean(t, ctx)

		env := &domain.Environment{
			ProjectID: testutil.ID("proj-env-no-plaintext-fallback-" + newID()),
			Name:      "No Fallback",
			Slug:      "no-fallback",
			Variables: map[string]string{"API_TOKEN": "encrypted-token"},
		}
		require.NoError(t, q.CreateEnvironment(ctx, scopedProject(env.ProjectID), env))

		unsealed := store.New(testDB.Pool)
		_, err := unsealed.GetResolvedEnvironmentVariables(ctx, scopedProject(env.ProjectID), env.ID)
		require.ErrorIs(t, err, store.ErrSealerNotConfigured)

		_, err = testDB.Pool.Exec(ctx, `UPDATE secrets SET value_sealed = 'not-an-envelope' WHERE environment_id = $1`, env.ID)
		require.NoError(t, err)
		resolved, err := q.GetResolvedEnvironmentVariables(ctx, scopedProject(env.ProjectID), env.ID)
		require.Error(t, err)
		require.Nil(t, resolved)
	})
}

// TestLookupResolvedEnvironmentVariable pins PROJ-062: the nearest environment
// wins, and only the value asked for is opened.
func TestLookupResolvedEnvironmentVariable(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-env-lookup-" + newID())
	scope := scopedProject(projectID)
	parent := &domain.Environment{ProjectID: projectID, Name: "Parent", Slug: "parent", Variables: map[string]string{
		"ENDPOINT_URL": "https://parent.example.com",
		"INHERITED":    "from-parent",
	}}
	require.NoError(t, q.CreateEnvironment(ctx, scope, parent))
	child := &domain.Environment{ProjectID: projectID, Name: "Child", Slug: "child", ParentID: parent.ID, Variables: map[string]string{
		"ENDPOINT_URL": "https://child.example.com",
		"BROKEN":       "never-opened",
	}}
	require.NoError(t, q.CreateEnvironment(ctx, scope, child))
	_, err := testDB.Pool.Exec(ctx,
		`UPDATE secrets SET value_sealed = 'not-an-envelope' WHERE environment_id = $1 AND name = 'BROKEN'`, child.ID)
	require.NoError(t, err)

	for name, want := range map[string]string{
		"ENDPOINT_URL": "https://child.example.com",
		"INHERITED":    "from-parent",
	} {
		value, found, err := q.LookupResolvedEnvironmentVariable(ctx, scope, child.ID, name)
		require.NoError(t, err, name)
		require.True(t, found, name)
		require.Equal(t, want, value, name)
	}

	value, found, err := q.LookupResolvedEnvironmentVariable(ctx, scope, child.ID, "MISSING")
	require.NoError(t, err)
	require.False(t, found)
	require.Empty(t, value)

	_, found, err = q.LookupResolvedEnvironmentVariable(ctx, scope, child.ID, "BROKEN")
	require.ErrorIs(t, err, store.ErrValueNotOpened)
	require.False(t, found)

	_, err = q.GetResolvedEnvironmentVariables(ctx, scope, child.ID)
	require.ErrorIs(t, err, store.ErrValueNotOpened)
	require.ErrorContains(t, err, "variable BROKEN:")

	_, _, err = q.LookupResolvedEnvironmentVariable(ctx, scopedProject(testutil.ID("proj-env-lookup-other")), child.ID, "ENDPOINT_URL")
	require.ErrorIs(t, err, store.ErrEnvironmentNotFound)
}

func TestResolvedEnvironmentVariablesUseEncryptedParentChain(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	mustClean(t, ctx)

	projectID := testutil.ID("proj-env-encrypted-chain-" + newID())
	parent := &domain.Environment{
		ProjectID: projectID,
		Name:      "Parent",
		Slug:      "parent",
		Variables: map[string]string{"API_TOKEN": "parent-token", "SHARED": "parent"},
	}
	require.NoError(t, q.CreateEnvironment(ctx,
		scopedProject(parent.ProjectID), parent))

	child := &domain.Environment{
		ProjectID: projectID,
		Name:      "Child",
		Slug:      "child",
		ParentID:  parent.ID,
		Variables: map[string]string{"SHARED": "child"},
	}
	require.NoError(t, q.CreateEnvironment(ctx,
		scopedProject(child.ProjectID), child))

	resolved, err := q.GetResolvedEnvironmentVariables(ctx, scopedProject(child.ProjectID), child.ID)
	require.NoError(t, err)

	want := map[string]string{"API_TOKEN": "parent-token", "SHARED": "child"}
	if gotJSON, _ := json.Marshal(resolved); len(resolved) != len(want) {
		require.Failf(t, "test failure",

			"resolved = %s, want %v", gotJSON, want)
	}
	for key, value := range want {
		require.Equal(t, value,

			resolved[key])
	}
}

func TestGetResolvedEnvironmentVariables_NotFound(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, err := q.GetResolvedEnvironmentVariables(ctx, scopedProject(newID()), newID())
	require.ErrorIs(t, err, store.
		ErrEnvironmentNotFound)
}

// TestGetResolvedEnvironmentVariables_CrossTenantSeedReturnsNotFound_PROJ029 is the
// regression guard for the unscoped-resolve finding: resolving an environment
// id while scoped to a different project must not return or decrypt that
// environment's variables. The seed row is filtered by project_id so a snapshot
// id leaked across tenants cannot recover another tenant's secrets.
func TestGetResolvedEnvironmentVariables_CrossTenantSeedReturnsNotFound_PROJ029(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	mustClean(t, ctx)

	ownerProject := testutil.ID("proj-owner-" + newID())
	attackerProject := testutil.ID("proj-attacker-" + newID())

	env := &domain.Environment{
		ProjectID: ownerProject,
		Name:      "Secrets",
		Slug:      "secrets",
		Variables: map[string]string{"API_TOKEN": "owner-secret"},
	}
	require.NoError(t, q.CreateEnvironment(ctx, scopedProject(env.ProjectID), env))

	// Same id, attacker's project: must not resolve the owner's chain.
	_, err := q.GetResolvedEnvironmentVariables(ctx, scopedProject(attackerProject), env.ID)
	require.ErrorIs(t, err, store.ErrEnvironmentNotFound)

	// Sanity: the owning project still resolves correctly.
	resolved, err := q.GetResolvedEnvironmentVariables(ctx, scopedProject(ownerProject), env.ID)
	require.NoError(t, err)
	require.Equal(t, "owner-secret", resolved["API_TOKEN"])
}

// TestGetResolvedEnvironmentVariables_MaxDepthChainResolves builds a chain of
// exactly the resolver's CTE depth ceiling (10) and confirms it resolves
// without error. Previously, the truncation guard inspected the leaf's
// parent_id instead of the deepest returned ancestor's, so any chain whose
// leaf had a parent — including valid full-length ones — wrongly tripped
// "exceeded max inheritance depth".
func TestGetResolvedEnvironmentVariables_MaxDepthChainResolves(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	mustClean(t, ctx)

	projectID := testutil.ID("proj-env-maxdepth-ok-" + newID())
	const chainLen = 10 // matches the maxDepth constant in environments.go

	var parentID string
	var leafID string
	for i := range chainLen {
		env := &domain.Environment{
			ProjectID: projectID,
			Name:      "depth-" + strconv.Itoa(i),
			Slug:      "depth-" + strconv.Itoa(i) + "-" + newID(),
			ParentID:  parentID,
			Variables: map[string]string{"LEVEL": strconv.Itoa(i)},
		}
		require.NoError(t, q.CreateEnvironment(ctx,
			scopedProject(env.ProjectID), env))

		parentID = env.ID
		leafID = env.ID
	}

	resolved, err := q.GetResolvedEnvironmentVariables(ctx, scopedProject(projectID), leafID)
	require.NoError(t, err)

	// The leaf's overlay wins; the variables map should reflect the deepest
	// child's LEVEL value.
	if got, want := resolved["LEVEL"], strconv.Itoa(chainLen-1); got != want {
		require.Failf(t, "test failure",

			"resolved[LEVEL] = %q, want %q (leaf overlay)", got, want)
	}
}

// A chain longer than the resolver follows cannot be written: the parent that
// would make it too long is refused.
func TestGetResolvedEnvironmentVariables_TruncatedChainErrors(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-env-maxdepth-overflow-" + newID())
	var parentID string
	for i := range 11 {
		env := &domain.Environment{
			ProjectID: projectID,
			Name:      "depth-" + strconv.Itoa(i),
			Slug:      "depth-" + strconv.Itoa(i),
			ParentID:  parentID,
		}
		err := q.CreateEnvironment(ctx, scopedProject(projectID), env)
		if i == 10 {
			require.ErrorIs(t, err, store.ErrEnvironmentParentDepth)
			return
		}
		require.NoError(t, err)
		parentID = env.ID
	}
}

// An update that carries an empty variable set removes every variable; one
// that carries none leaves them.
func TestUpdateEnvironment_EmptyVariablesRemoveAll_PROJ030(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	q.SetSecretEncryptionKey("0123456789abcdef0123456789abcdef")
	mustClean(t, ctx)

	env := &domain.Environment{
		ProjectID: testutil.ID("proj-env-clear-" + newID()),
		Name:      "Staging",
		Slug:      "staging",
		Variables: map[string]string{"ENDPOINT_URL": "https://example.com", "TOKEN": "t"},
	}
	scope := scopedProject(env.ProjectID)
	require.NoError(t, q.CreateEnvironment(ctx, scope, env))

	env.Variables = nil
	require.NoError(t, q.UpdateEnvironment(ctx, scope, env))
	kept, err := q.GetResolvedEnvironmentVariables(ctx, scope, env.ID)
	require.NoError(t, err)
	require.Len(t, kept, 2)

	env.Variables = map[string]string{}
	require.NoError(t, q.UpdateEnvironment(ctx, scope, env))
	left, err := q.GetResolvedEnvironmentVariables(ctx, scope, env.ID)
	require.NoError(t, err)
	require.Empty(t, left)
}
