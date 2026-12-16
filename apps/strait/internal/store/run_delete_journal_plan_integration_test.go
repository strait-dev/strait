//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// statementCapture keeps every statement that holds marker, with its arguments.
type statementCapture struct {
	marker     string
	mu         sync.Mutex
	statements []capturedStatement
}

type capturedStatement struct {
	sql  string
	args []any
}

func (c *statementCapture) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, c.marker) {
		c.mu.Lock()
		c.statements = append(c.statements, capturedStatement{sql: data.SQL, args: data.Args})
		c.mu.Unlock()
	}
	return ctx
}

func (c *statementCapture) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// A statement of queries bound to a project goes in a batch after the setting that names the project.
func (c *statementCapture) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	return ctx
}

func (c *statementCapture) TraceBatchQuery(ctx context.Context, conn *pgx.Conn, data pgx.TraceBatchQueryData) {
	c.TraceQueryStart(ctx, conn, pgx.TraceQueryStartData{SQL: data.SQL, Args: data.Args})
}

func (c *statementCapture) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

// workflowSideLoops runs del in a transaction it rolls back to capture the statements that hold marker, explains
// each with its real arguments against the same data, and returns, for each table only a workflow run has rows in,
// what its plan nodes did: for a partition of the journal how many times one ran, so a pruned or never run node
// counts nothing; for the pauses and the cleanup links, which are not partitioned, how many rows they read. Under
// "statements" it counts the statements it explained.
func workflowSideLoops(t *testing.T, ctx context.Context, marker string, del func(q *store.Queries) error) map[string]float64 {
	t.Helper()
	capture := &statementCapture{marker: marker}
	pool, err := testDB.TracedPool(ctx, capture)
	require.NoError(t, err)
	defer pool.Close()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, del(store.New(tx)))
	require.NoError(t, tx.Rollback(ctx))
	capture.mu.Lock()
	statements := capture.statements
	capture.mu.Unlock()
	loops := map[string]float64{}
	for _, statement := range statements {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		var planJSON []byte
		err = tx.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+statement.sql, statement.args...).Scan(&planJSON)
		require.NoError(t, tx.Rollback(ctx))
		require.NoError(t, err)
		var plans []struct {
			Plan map[string]any `json:"Plan"` //nolint:tagliatelle // EXPLAIN (FORMAT JSON) names the key Plan.
		}
		require.NoError(t, json.Unmarshal(planJSON, &plans))
		var walk func(node map[string]any)
		walk = func(node map[string]any) {
			relation, _ := node["Relation Name"].(string)
			if nodeType, _ := node["Node Type"].(string); nodeType != "ModifyTable" {
				n, _ := node["Actual Loops"].(float64)
				rows, _ := node["Actual Rows"].(float64)
				removed, _ := node["Rows Removed by Filter"].(float64)
				switch {
				case strings.HasPrefix(relation, "workflow_run_steps"):
					loops[relation] += n
				case relation == "workflow_run_pauses" || relation == "workflow_cleanups":
					loops[relation] += (rows + removed) * n
				}
			}
			children, _ := node["Plans"].([]any)
			for _, child := range children {
				walk(child.(map[string]any))
			}
		}
		walk(plans[0].Plan)
	}
	loops["statements"] = float64(len(statements))
	return loops
}

// A delete of runs takes the journal, the pause and the cleanup links of the workflow runs it deletes. A batch of
// job runs has none, and must not read the journal for them: the journal is the largest table of a workflow
// project, and a retention batch or a purge runs for every project.
func TestRunDeleteOfJobRunsReadsNoJournal_WFL255(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	project := newID()
	job := mustCreateJob(t, ctx, q, project)
	old := time.Now().Add(-40 * 24 * time.Hour)
	ids := make([]string, 0, 50)
	for range 50 {
		id := newID()
		_, err := testDB.Pool.Exec(ctx, `
			INSERT INTO runs (id, project_id, kind, state, dispatch_mode, definition_id, payload,
				attempt, max_attempts, ready_generation, created_at, finished_at)
			VALUES ($1, $2, 'job', 'completed', 'http', $3, '{}', 1, 3, 1, $4, $4)`, id, project, job.ID, old)
		require.NoError(t, err)
		ids = append(ids, id)
	}
	// Journal rows of other runs, in today's partition and in the default one, so a scan would find rows.
	for i := range 200 {
		run := uuid.Must(uuid.NewV7()).String()
		if i%2 == 1 {
			run = uuid.NewString()
		}
		insertJournalRow(ctx, t, run, newID())
	}
	_, err := testDB.Pool.Exec(ctx, `ANALYZE runs, workflow_run_steps`)
	require.NoError(t, err)

	t.Run("WFL-255 retention of a batch of job runs reads no partition of the journal", func(t *testing.T) {
		loops := workflowSideLoops(t, ctx, "gone_workflow_run_steps", func(q *store.Queries) error {
			deleted, err := retainFor(ctx, q, project, 30*24*time.Hour)
			if err == nil {
				assert.EqualValues(t, len(ids), deleted)
			}
			return err
		})
		require.InDelta(t, 1.0, loops["statements"], 0, "the delete is one statement")
		delete(loops, "statements")
		for relation, n := range loops {
			assert.Zero(t, n, "%s is read for a batch of job runs", relation)
		}
	})

	t.Run("WFL-255 the purge of a batch of job runs reads no partition of the journal", func(t *testing.T) {
		loops := workflowSideLoops(t, ctx, "DELETE FROM workflow_", func(q *store.Queries) error {
			return store.DeleteRunSideRowsForTest(ctx, q, ids)
		})
		assert.Zero(t, loops["statements"], "no statement touches a table of workflow runs")
		delete(loops, "statements")
		for relation, n := range loops {
			assert.Zero(t, n, "%s is read for a batch of job runs", relation)
		}
	})
}
