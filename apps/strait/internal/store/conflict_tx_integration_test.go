//go:build integration

package store_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The API runs a request in one transaction and commits it after a client
// error. A unique violation aborts a transaction, so a store call that raised
// one and was answered with a 4xx made the commit fail with a 500. Each case
// pins that the refusal leaves the transaction usable and its other work
// committed.

// commitsOtherWorkAfterRefusal begins a transaction, runs refuse inside it, then
// checks that the transaction still runs statements and commits what it
// wrote: other holds an extra write made after the refusal.
func commitsOtherWorkAfterRefusal(t *testing.T, refuse func(ctx context.Context, txq *store.Queries) error, want error, other func(ctx context.Context, txq *store.Queries) error) {
	t.Helper()
	ctx := context.Background()

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	txq := store.New(tx)

	err = refuse(ctx, txq)
	require.ErrorIs(t, err, want)

	var one int
	require.NoError(t, tx.QueryRow(ctx, `SELECT 1`).Scan(&one), "the transaction stays usable after the refusal")
	require.NoError(t, other(ctx, txq), "the transaction takes more work after the refusal")
	assert.NoError(t, tx.Commit(ctx), "the refusal does not abort the transaction")
}

func TestEventKeyConflictKeepsTransactionUsable(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-evt-key-" + newID())
	job := mustCreateJob(t, ctx, q, projectID)
	run := mustCreateRun(t, ctx, q, job)
	newTrigger := func(key string) *domain.EventTrigger {
		now := time.Now()
		return &domain.EventTrigger{
			ID:          newID(),
			EventKey:    key,
			ProjectID:   projectID,
			SourceType:  "job_run",
			JobRunID:    run.ID,
			Status:      "waiting",
			TimeoutSecs: 60,
			RequestedAt: now,
			ExpiresAt:   now.Add(time.Minute),
		}
	}
	require.NoError(t, q.CreateEventTrigger(ctx, newTrigger("order.created")))

	t.Run("REST-200 a taken event key is refused and the transaction commits other work", func(t *testing.T) {
		commitsOtherWorkAfterRefusal(t,
			func(ctx context.Context, txq *store.Queries) error {
				return txq.CreateEventTrigger(ctx, newTrigger("order.created"))
			},
			store.ErrEventKeyConflict,
			func(ctx context.Context, txq *store.Queries) error {
				return txq.CreateEventTrigger(ctx, newTrigger("order.shipped"))
			})

		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT COUNT(*) FROM event_triggers WHERE project_id = $1`, projectID).Scan(&n))
		assert.Equal(t, 2, n, "the refused trigger was not saved and the other one was")
	})
}

func TestProjectSlugConflictKeepsTransactionUsable(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	const org = "org-project-slug-tx"
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: testutil.ID("proj-slug-a-" + newID()), OrgID: org, Name: "a", Slug: "same"}))

	t.Run("REST-201 a taken project slug is refused and the transaction commits other work", func(t *testing.T) {
		otherID := testutil.ID("proj-slug-c-" + newID())
		commitsOtherWorkAfterRefusal(t,
			func(ctx context.Context, txq *store.Queries) error {
				return txq.CreateProject(ctx, &domain.Project{ID: testutil.ID("proj-slug-b-" + newID()), OrgID: org, Name: "b", Slug: "same"})
			},
			store.ErrProjectSlugTaken,
			func(ctx context.Context, txq *store.Queries) error {
				return txq.CreateProject(ctx, &domain.Project{ID: otherID, OrgID: org, Name: "c", Slug: "different"})
			})

		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM projects WHERE id = $1`, otherID).Scan(&n))
		assert.Equal(t, 1, n, "the work after the refusal was committed")
	})
}

// A statement that fails inside an open transaction ends only its savepoint
// when it runs through the store's isolation, so the caller's transaction
// keeps what it wrote before it.
func TestEnvironmentDeleteConflictKeepsTransactionUsable(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-env-delete-" + newID())
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, Name: "env delete"}))
	parent := &domain.Environment{ProjectID: projectID, Name: "parent", Slug: "parent"}
	projectScope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	require.NoError(t, q.CreateEnvironment(ctx, projectScope, parent))
	child := &domain.Environment{ProjectID: projectID, Name: "child", Slug: "child", ParentID: parent.ID}
	require.NoError(t, q.CreateEnvironment(ctx, projectScope, child))

	t.Run("REST-202 deleting an environment others inherit from is refused and the transaction commits other work", func(t *testing.T) {
		ctx := context.Background()
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		txq := store.New(tx)
		txq.SetSealer(testSealer(t))

		err = txq.DeleteEnvironment(ctx, projectScope, parent.ID)
		require.ErrorIs(t, err, store.ErrEnvironmentHasChildren)

		var one int
		require.NoError(t, tx.QueryRow(ctx, `SELECT 1`).Scan(&one), "the transaction stays usable after the refusal")
		other := &domain.Environment{ProjectID: projectID, Name: "other", Slug: "other"}
		require.NoError(t, txq.CreateEnvironment(ctx, projectScope, other))
		assert.NoError(t, tx.Commit(ctx), "the refusal does not abort the transaction")

		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM environments WHERE id = $1`, other.ID).Scan(&n))
		assert.Equal(t, 1, n, "the work after the refusal was committed")
	})
}

func TestCreateConflictsKeepTransactionUsable(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := testutil.ID("proj-create-conflicts-" + newID())
	projectScope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, Name: "create conflicts"}))

	t.Run("REST-203 a taken job slug is refused and the transaction commits other work", func(t *testing.T) {
		first := baseJob(newID(), projectID)
		first.Slug = "taken"
		require.NoError(t, q.CreateJob(ctx, first))
		later := baseJob(newID(), projectID)

		commitsOtherWorkAfterRefusal(t,
			func(ctx context.Context, txq *store.Queries) error {
				dup := baseJob(newID(), projectID)
				dup.Slug = "taken"
				return txq.CreateJob(ctx, dup)
			},
			store.ErrJobSlugConflict,
			func(ctx context.Context, txq *store.Queries) error { return txq.CreateJob(ctx, later) })

		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE project_id = $1 AND slug = $2`, projectID, "taken").Scan(&n))
		assert.Equal(t, 1, n)
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE id = $1`, later.ID).Scan(&n))
		assert.Equal(t, 1, n, "the work after the refusal was committed")
	})

	t.Run("REST-204 a taken environment slug is refused on create and rename, and the transaction commits other work", func(t *testing.T) {
		taken := &domain.Environment{ProjectID: projectID, Name: "taken", Slug: "taken"}
		require.NoError(t, q.CreateEnvironment(ctx, projectScope, taken))
		renamed := &domain.Environment{ProjectID: projectID, Name: "renamed", Slug: "renamed"}
		require.NoError(t, q.CreateEnvironment(ctx, projectScope, renamed))
		later := &domain.Environment{ProjectID: projectID, Name: "later", Slug: "later"}

		commitsOtherWorkAfterRefusal(t,
			func(ctx context.Context, txq *store.Queries) error {
				return txq.CreateEnvironment(ctx, projectScope, &domain.Environment{ProjectID: projectID, Name: "dup", Slug: "taken"})
			},
			store.ErrEnvironmentSlugTaken,
			func(ctx context.Context, txq *store.Queries) error {
				renamed.Slug = "taken"
				err := txq.UpdateEnvironment(ctx, projectScope, renamed)
				if !errors.Is(err, store.ErrEnvironmentSlugTaken) {
					return fmt.Errorf("rename onto a taken slug: %w", err)
				}
				renamed.Slug = "renamed"
				return txq.CreateEnvironment(ctx, projectScope, later)
			})

		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM environments WHERE id = $1`, later.ID).Scan(&n))
		assert.Equal(t, 1, n, "the work after the refusals was committed")
	})

	t.Run("REST-205 a taken secret key is refused and the transaction commits other work", func(t *testing.T) {
		env := &domain.Environment{ProjectID: projectID, Name: "secrets", Slug: "secrets"}
		require.NoError(t, q.CreateEnvironment(ctx, projectScope, env))
		newSecret := func(key string) *domain.JobSecret {
			return &domain.JobSecret{ProjectID: projectID, Environment: env.ID, SecretKey: key, Value: domain.NewSecretValue([]byte("v"))}
		}
		require.NoError(t, q.CreateJobSecret(ctx, projectScope, newSecret("TAKEN")))

		commitsOtherWorkAfterRefusal(t,
			func(ctx context.Context, txq *store.Queries) error {
				txq.SetSealer(testSealer(t))
				return txq.CreateJobSecret(ctx, projectScope, newSecret("TAKEN"))
			},
			store.ErrJobSecretExists,
			func(ctx context.Context, txq *store.Queries) error {
				return txq.CreateJobSecret(ctx, projectScope, newSecret("LATER"))
			})

		var n int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM secrets WHERE project_id = $1 AND name = 'LATER'`, projectID).Scan(&n))
		assert.Equal(t, 1, n, "the work after the refusal was committed")
	})
}
