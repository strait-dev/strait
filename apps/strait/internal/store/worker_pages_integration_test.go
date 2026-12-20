//go:build integration

package store_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// REST-125: a walk over the pages of a list, while rows are added and workers connect again, has every row that
// was there at the start once.
func TestREST125_WorkerListsPageWhileRowsAreAdded(t *testing.T) {
	ctx := t.Context()
	q := mustStore(t)
	mustClean(t, ctx)
	project := newID()
	scope := scopedProject(project)
	const rows, pageSize = 7, 2
	// Three workers share each registration time, so a page ends between two of them.
	start := time.Now().Add(-time.Hour).Truncate(time.Second)
	addWorker := func(id string, at time.Time) {
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO workers (id, project_id, queue_name, registered_at) VALUES ($1, $2, 'default', $3)`, id, project, at)
		require.NoError(t, err)
	}
	owner := "worker-" + newID()
	addTask := func(at time.Time) string {
		id := newID()
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO worker_tasks (id, worker_id, run_id, project_id, status, assigned_at) VALUES ($1, $5, $2, $3, 'completed', $4)`,
			id, newID(), project, at, owner)
		require.NoError(t, err)
		return id
	}
	var workers, tasks []string
	for i := range rows {
		at := start.Add(time.Duration(i/3) * time.Second)
		id := owner
		if i > 0 {
			id = "worker-" + newID()
		}
		addWorker(id, at)
		workers, tasks = append(workers, id), append(tasks, addTask(at))
	}
	walk := func(page func(cursor *domain.PageCursor) (ids []string, next *domain.PageCursor)) []string {
		var seen []string
		var cursor *domain.PageCursor
		for {
			ids, next := page(cursor)
			if len(ids) == 0 {
				return seen
			}
			seen, cursor = append(seen, ids...), next
			addWorker("worker-"+newID(), time.Now())
			addTask(time.Now())
			// The oldest worker, which no page had yet, connects again.
			require.NoError(t, q.RegisterWorker(ctx, &domain.Worker{ID: owner, ProjectID: project, QueueName: "default", Status: domain.WorkerStatusActive}))
		}
	}
	seen := walk(func(cursor *domain.PageCursor) (ids []string, next *domain.PageCursor) {
		page, err := q.ListWorkersPage(ctx, scope, "", pageSize, cursor)
		require.NoError(t, err)
		for _, w := range page {
			ids, next = append(ids, w.ID), &domain.PageCursor{CreatedAt: w.RegisteredAt, ID: w.ID}
		}
		return ids, next
	})
	assert.ElementsMatch(t, workers, seen)
	seen = walk(func(cursor *domain.PageCursor) (ids []string, next *domain.PageCursor) {
		page, err := q.ListWorkerTasksPage(ctx, scope, owner, "", pageSize, cursor)
		require.NoError(t, err)
		for _, task := range page {
			ids, next = append(ids, task.ID), &domain.PageCursor{CreatedAt: task.AssignedAt, ID: task.ID}
		}
		return ids, next
	})
	assert.Len(t, seen, len(tasks)+rows/pageSize+1, "the tasks from before the walk and those added by the first walk")
	assert.Subset(t, seen, tasks)

	none, err := q.ListWorkersPage(ctx, scopedProject(newID()), "", 10, nil)
	require.NoError(t, err)
	assert.Empty(t, none)
}
