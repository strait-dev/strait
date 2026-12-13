//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// A write under a project scope binds that project itself. It works inside a
// transaction held to a sibling, as when an organization key acts on one, and
// from a context with no scope, and either way it leaves the caller's setting as
// it was.
func TestScopedWriteBindsItsProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	owner := mustStore(t)

	for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeCacheStatement, pgx.QueryExecModeCacheDescribe} {
		app := appRolePool(t, ctx, mode, nil)
		q := store.NewWithContextRouting(store.NewScopedPool(app, app, false))
		q.SetSealer(testSealer(t))

		writes := func(t *testing.T, ctx context.Context, scope store.ProjectScope) {
			t.Helper()
			// One statement, a transaction of several, and a refused write.
			group := &domain.JobGroup{Name: "bound", Slug: "bound-" + newID()}
			require.NoError(t, q.CreateJobGroup(ctx, scope, group))
			env := &domain.Environment{Name: "bound", Slug: "bound-" + newID(), Variables: map[string]string{"A": "b"}}
			require.NoError(t, q.CreateEnvironment(ctx, scope, env))
			require.ErrorIs(t, q.DeleteJobGroup(ctx, scope, newID()), store.ErrJobGroupNotFound)
			require.NoError(t, q.DeleteJobGroup(ctx, scope, group.ID))
		}
		committed := func(t *testing.T, scope store.ProjectScope) {
			t.Helper()
			var left int
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				SELECT (SELECT count(*) FROM environments WHERE project_id = $1)
				     - (SELECT count(*) FROM job_groups WHERE project_id = $1)`, scope.ProjectID()).Scan(&left))
			assert.Equal(t, 1, left, "the environment stays and the group is gone")
		}

		t.Run("DB-025 in a transaction held to a sibling "+mode.String(), func(t *testing.T) {
			sibling, target := newID(), newID()
			require.NoError(t, q.WithTx(store.ProjectScopedContext(ctx, sibling), func(txCtx context.Context, tx store.DBTX) error {
				writes(t, txCtx, scopedProject(target))

				var bound string
				require.NoError(t, tx.QueryRow(txCtx, `SELECT current_setting('app.current_project_id')`).Scan(&bound))
				assert.Equal(t, sibling, bound, "the caller's project is back")
				return nil
			}))
			committed(t, scopedProject(target))
		})

		t.Run("DB-025 with no scope on the context "+mode.String(), func(t *testing.T) {
			scope := scopedProject(newID())
			writes(t, ctx, scope)
			committed(t, scope)
		})

		t.Run("DB-025 a row of another project stays out of reach "+mode.String(), func(t *testing.T) {
			victim := &domain.JobGroup{Name: "theirs", Slug: "theirs-" + newID()}
			theirs := scopedProject(newID())
			require.NoError(t, owner.CreateJobGroup(ctx, theirs, victim))

			require.ErrorIs(t, q.DeleteJobGroup(ctx, scopedProject(newID()), victim.ID), store.ErrJobGroupNotFound)
		})
	}
}

// A write that names its project as a plain id binds that project the way a
// write under a scope does: inside a transaction held to a sibling, and from a
// context with no scope, and it reaches only the rows of the project it names.
func TestWriteByProjectIDBindsItsProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	owner := mustStore(t)

	register := func(t *testing.T, projectID, workerID string) {
		t.Helper()
		require.NoError(t, owner.RegisterWorker(ctx, &domain.Worker{
			ID: workerID, ProjectID: projectID, QueueName: "default", Hostname: "host", Version: "1.0",
			Status: domain.WorkerStatusActive,
		}))
	}
	status := func(t *testing.T, projectID, workerID string) string {
		t.Helper()
		var got string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT status FROM workers WHERE id = $1 AND project_id = $2`, workerID, projectID).Scan(&got))
		return got
	}

	for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeCacheStatement, pgx.QueryExecModeCacheDescribe} {
		app := appRolePool(t, ctx, mode, nil)
		q := store.NewWithContextRouting(store.NewScopedPool(app, app, false))
		offline := string(domain.WorkerStatusOffline)
		end := func(ctx context.Context, workerID, projectID string) error {
			_, err := q.EndWorkerStream(ctx, store.WorkerStreamEnd{WorkerID: workerID, ProjectID: projectID})
			return err
		}

		t.Run("DB-025 in a transaction held to a sibling "+mode.String(), func(t *testing.T) {
			sibling, target, workerID := newID(), newID(), "bound-"+newID()
			register(t, target, workerID)
			require.NoError(t, q.WithTx(store.ProjectScopedContext(ctx, sibling), func(txCtx context.Context, tx store.DBTX) error {
				require.NoError(t, end(txCtx, workerID, target))

				var bound string
				require.NoError(t, tx.QueryRow(txCtx, `SELECT current_setting('app.current_project_id')`).Scan(&bound))
				assert.Equal(t, sibling, bound, "the caller's project is back")
				return nil
			}))
			assert.Equal(t, offline, status(t, target, workerID))
		})

		t.Run("DB-025 with no scope on the context "+mode.String(), func(t *testing.T) {
			target, workerID := newID(), "bound-"+newID()
			register(t, target, workerID)
			require.NoError(t, end(ctx, workerID, target))
			assert.Equal(t, offline, status(t, target, workerID))
		})

		t.Run("DB-025 a row of another project stays out of reach "+mode.String(), func(t *testing.T) {
			theirs, mine, workerID := newID(), newID(), "bound-"+newID()
			register(t, theirs, workerID)
			require.NoError(t, end(ctx, workerID, mine))
			assert.Equal(t, string(domain.WorkerStatusActive), status(t, theirs, workerID),
				"naming a project binds that project, so another project's row is not reached")
		})
	}
}

// A write of a record binds the project the record names, from a context that
// names none, and is turned back by a context that names another.
func TestWriteOfRecordBindsItsProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)

	for _, mode := range []pgx.QueryExecMode{pgx.QueryExecModeCacheStatement, pgx.QueryExecModeCacheDescribe} {
		app := appRolePool(t, ctx, mode, nil)
		q := store.NewWithContextRouting(store.NewScopedPool(app, app, false))
		worker := func(projectID string) *domain.Worker {
			return &domain.Worker{ID: "rec-" + newID(), ProjectID: projectID, QueueName: "default", Hostname: "h", Version: "1", Status: domain.WorkerStatusActive}
		}
		exists := func(t *testing.T, w *domain.Worker) bool {
			t.Helper()
			var n int
			require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM workers WHERE id = $1 AND project_id = $2`, w.ID, w.ProjectID).Scan(&n))
			return n == 1
		}

		t.Run("DB-025 from a context that names no project "+mode.String(), func(t *testing.T) {
			w := worker(newID())
			require.NoError(t, q.RegisterWorker(ctx, w))
			assert.True(t, exists(t, w))
		})
		t.Run("DB-025 from the platform scope "+mode.String(), func(t *testing.T) {
			w := worker(newID())
			require.NoError(t, q.RegisterWorker(store.PlatformContext(ctx, store.PlatformExecutor), w))
			assert.True(t, exists(t, w))
		})
		t.Run("DB-025 a context that names another project turns the record back "+mode.String(), func(t *testing.T) {
			w := worker(newID())
			require.ErrorIs(t, q.RegisterWorker(store.ProjectScopedContext(ctx, newID()), w), store.ErrScopeMismatch)
			assert.False(t, exists(t, w))
		})
		t.Run("DB-025 its own project writes "+mode.String(), func(t *testing.T) {
			w := worker(newID())
			require.NoError(t, q.RegisterWorker(store.ProjectScopedContext(ctx, w.ProjectID), w))
			assert.True(t, exists(t, w))
		})
	}
}
