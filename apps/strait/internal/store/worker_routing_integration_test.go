//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

var routingScope = store.NewSystemScope("worker-routing")

func TestRoutableWorkers(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	mustClean(t, ctx)
	q := mustStore(t)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-routing"))
	project, elsewhere := job.ProjectID, mustCreateJob(t, ctx, q, testutil.ID("project-routing-other")).ProjectID
	dev, prod := uuid.NewString(), uuid.NewString()
	for name, id := range map[string]string{"dev": dev, "prod": prod} {
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO environments (id, project_id, name, slug) VALUES ($1, $2, $3, $3)`, id, project, name)
		require.NoError(t, err)
	}
	// worker writes a row that can be sent tasks, then applies change to it.
	worker := func(id, projectID, change string) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO workers (id, project_id, gateway_id, queues, slots_total, stream_lease_expires_at)
			VALUES ($1, $2, 'gw', '{default,mail}', 4, now() + interval '1 hour')`, id, projectID)
		require.NoError(t, err)
		if change != "" {
			_, err = testDB.Pool.Exec(ctx, `UPDATE workers SET `+change+` WHERE id = $1 AND project_id = $2`, id, projectID)
			require.NoError(t, err)
		}
	}
	worker("plain", project, "")
	worker("picky", project, "job_slugs = '{resize}'")
	worker("in-dev", project, "environment_id = '"+dev+"'")
	worker("draining", project, "status = 'draining'")
	worker("offline", project, "status = 'offline'")
	worker("stale", project, "stream_lease_expires_at = now() - interval '1 second'")
	worker("no-lease", project, "stream_lease_expires_at = NULL")
	worker("no-gateway", project, "gateway_id = NULL")
	worker("plain", elsewhere, "")
	worker("carrying", project, "slots_carried = 3")
	open := func(workerID, projectID, engine, status string) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO worker_tasks (worker_id, run_id, project_id, status, engine_id) VALUES ($1, $2, $3, $4, NULLIF($5, ''))`,
			workerID, openRunID(t, ctx, q, job), projectID, status, engine)
		require.NoError(t, err)
	}
	open("plain", project, "other", "assigned")
	open("plain", project, "", "accepted")
	open("plain", project, "me", "accepted")
	open("plain", project, "other", "completed")
	open("offline", project, "other", "assigned")
	open("carrying", project, "", "accepted")

	plain := store.RoutableWorker{
		WorkerID: "plain", ProjectID: project, GatewayID: "gw", Queues: []string{"default", "mail"}, JobSlugs: []string{}, WorkflowSlugs: []string{},
		SlotsTotal: 4, OpenTasks: 1,
	}
	picky, inDev, other, carrying := plain, plain, plain, plain
	// A task no engine waits for came over a stream the worker had before this gateway's, so its slot is
	// one of the carried ones.
	carrying.WorkerID, carrying.SlotsCarried, carrying.OpenTasks = "carrying", 3, 0
	picky.WorkerID, picky.JobSlugs, picky.OpenTasks = "picky", []string{"resize"}, 0
	inDev.WorkerID, inDev.EnvironmentID, inDev.OpenTasks = "in-dev", dev, 0
	other.ProjectID, other.OpenTasks = elsewhere, 0

	t.Run("WRK-125 the fleet is the workers a gateway delivers to with the tasks of other engines", func(t *testing.T) {
		found, err := q.ListRoutableWorkers(ctx, routingScope, "me")
		require.NoError(t, err)
		assert.ElementsMatch(t, []store.RoutableWorker{plain, picky, inDev, other, carrying}, found)
	})

	t.Run("WRK-125 a choice is confirmed in its own project, environment and queue only", func(t *testing.T) {
		choice := func(projectID, environment, queue, worker string) store.WorkerChoice {
			return store.WorkerChoice{ProjectID: projectID, EnvironmentID: environment, Queue: queue, WorkerID: worker}
		}
		asked := []store.WorkerChoice{
			choice(project, "", "default", "draining"),
			choice(project, "", "mail", "plain"),
			choice(project, prod, "default", "plain"),
			choice(project, "", "default", "plain"),
			choice(elsewhere, "", "default", "plain"),
			choice(project, "", "default", "picky"),
			choice(project, dev, "default", "in-dev"),
			choice(project, prod, "default", "in-dev"),
			choice(project, "", "default", "in-dev"),
			choice(elsewhere, "", "default", "picky"),
			choice(project, "", "unknown", "plain"),
			choice(project, "", "default", "offline"),
			choice(project, "", "default", "stale"),
			choice(project, "", "default", "no-lease"),
			choice(project, "", "default", "no-gateway"),
			choice(project, "", "default", "never-seen"),
			choice(project, "", "default", "carrying"),
		}
		confirmed, err := q.ConfirmWorkerChoices(ctx, routingScope, "me", asked)
		require.NoError(t, err)
		want := []*store.RoutableWorker{nil, &plain, &plain, &plain, &other, &picky, &inDev, nil, nil, nil, nil, nil, nil, nil, nil, nil, &carrying}
		assert.Equal(t, want, confirmed)
	})

	t.Run("WRK-125 the fleet is read for the platform only", func(t *testing.T) {
		_, err := q.ListRoutableWorkers(ctx, store.SystemScope{}, "me")
		require.Error(t, err)
		_, err = q.ConfirmWorkerChoices(ctx, store.SystemScope{}, "me", nil)
		require.Error(t, err)
	})
}

func openRunID(t *testing.T, ctx context.Context, q *store.Queries, job *domain.Job) string {
	t.Helper()
	run := testutil.BuildRun(job, &testutil.RunOpts{})
	require.NoError(t, q.CreateRun(ctx, run))
	return run.ID
}

// The engine confirms the workers of every batch, so that must not cost more with more workers, and
// the fleet is read in one pass whatever the planner expects.
func TestRoutableWorkersPlans(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	mustClean(t, ctx)
	q := mustStore(t)
	project := mustCreateJob(t, ctx, q, testutil.ID("project-routing-plans")).ProjectID
	const fleet, chosen = 5000, 60
	ids := make([]string, fleet)
	choices := make([]store.WorkerChoice, chosen)
	for i := range ids {
		ids[i] = fmt.Sprintf("many-%d", i)
	}
	for i := range choices {
		choices[i] = store.WorkerChoice{ProjectID: project, Queue: "default", WorkerID: ids[i*(fleet/chosen)]}
	}
	// The planner learns of no open task, which is when it guesses worst.
	_, err := testDB.Pool.Exec(ctx, `ANALYZE worker_tasks`)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `INSERT INTO workers (id, project_id, gateway_id, queues, slots_total, stream_lease_expires_at)
		SELECT unnest($2::text[]), $1, 'gw', '{default}', 4, now() + interval '1 hour'`, project, ids)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `ANALYZE workers`)
	require.NoError(t, err)
	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	// The tasks need no runs here, and the rollback takes them away.
	_, err = tx.Exec(ctx, `SET LOCAL session_replication_role = replica`)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `INSERT INTO worker_tasks (worker_id, run_id, project_id, status, engine_id)
		SELECT w, gen_random_uuid(), $1, 'accepted', 'other' FROM unnest($2::text[]) w, generate_series(1, 3)`, project, ids)
	require.NoError(t, err)

	plan := func(t *testing.T, marker string, call func(*store.Queries) error) map[string]any {
		t.Helper()
		capture := &moveCapture{marker: marker}
		pool, err := testDB.TracedPool(ctx, capture)
		require.NoError(t, err)
		defer pool.Close()
		require.NoError(t, call(store.New(pool)))
		capture.mu.Lock()
		sqlText, args := capture.sql, capture.args
		capture.mu.Unlock()
		require.NotEmpty(t, sqlText)
		var planJSON []byte
		require.NoError(t, tx.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+sqlText, args...).Scan(&planJSON))
		var plans []struct {
			Plan map[string]any `json:"Plan"`
		}
		require.NoError(t, json.Unmarshal(planJSON, &plans))
		return plans[0].Plan
	}

	t.Run("WRK-125 confirming a batch reads its own workers and no other", func(t *testing.T) {
		node := plan(t, "unnest($2::uuid[]", func(q *store.Queries) error {
			_, err := q.ConfirmWorkerChoices(ctx, routingScope, "me", choices)
			return err
		})
		assert.InDelta(t, chosen, node["Actual Rows"], 0)
		assert.Zero(t, rowsDropped(node), "%v", node)
	})

	t.Run("WRK-125 the fleet is read in one pass", func(t *testing.T) {
		node := plan(t, "UNION ALL", func(q *store.Queries) error {
			_, err := q.ListRoutableWorkers(ctx, routingScope, "me")
			return err
		})
		assert.InDelta(t, 2*fleet, node["Actual Rows"], 0, "the workers, and one row for each with open tasks")
		assert.LessOrEqual(t, rowsDropped(node), float64(fleet), "%v", node)
	})
}
