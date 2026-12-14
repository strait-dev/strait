//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

func livenessOf(project string, ids ...string) []store.WorkerLiveness {
	workers := make([]store.WorkerLiveness, len(ids))
	for i, id := range ids {
		workers[i] = store.WorkerLiveness{
			WorkerID: id, ProjectID: project, Status: "active", LeaseExpiresAt: time.Now().Add(time.Minute), Seen: true,
		}
	}
	return workers
}

func TestFlushWorkerLiveness(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	mustClean(t, ctx)
	q := mustStore(t)
	project := mustCreateJob(t, ctx, q, testutil.ID("project-liveness")).ProjectID

	t.Run("WRK-240 each worker is renewed, connected elsewhere or unknown", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO workers (id, project_id, gateway_id) VALUES ('here', $1, 'gw-1'), ('there', $1, 'gw-2')`, project)
		require.NoError(t, err)

		written, moved, err := q.FlushWorkerLiveness(ctx, "gw-1", livenessOf(project, "here", "there", "unknown"))

		require.NoError(t, err)
		assert.Equal(t, []store.ActiveWorkerRef{{WorkerID: "here", ProjectID: project}}, written)
		assert.Equal(t, []store.ActiveWorkerRef{{WorkerID: "there", ProjectID: project}}, moved)
	})

	t.Run("WRK-260 an empty-string gateway id matches an all process and a newer registration counts as written", func(t *testing.T) {
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO workers (id, project_id, gateway_id, registration_id) VALUES ('all-newer', $1, '', $2)`, project, testutil.ID("other-registration"))
		require.NoError(t, err)
		rows := livenessOf(project, "all-newer")
		rows[0].Registrations = []string{testutil.ID("own-registration")}

		written, moved, err := q.FlushWorkerLiveness(ctx, "", rows)
		require.NoError(t, err)
		assert.Contains(t, written, store.ActiveWorkerRef{WorkerID: "all-newer", ProjectID: project})
		assert.Empty(t, moved)
	})

	// The gateway of 10,000 workers writes half of them at once. A plan that compares each worker
	// with each other one took seconds, and the write gives up after five.
	t.Run("WRK-240 the cost of a flush grows with its workers and not with their square", func(t *testing.T) {
		const count = 2000
		ids := make([]string, count)
		for i := range ids {
			ids[i] = fmt.Sprintf("many-%d", i)
		}
		_, err := testDB.Pool.Exec(ctx, `INSERT INTO workers (id, project_id, gateway_id) SELECT unnest($2::text[]), $1, 'gw-1'`, project, ids)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `ANALYZE workers`)
		require.NoError(t, err)

		capture := &moveCapture{marker: "UPDATE workers"}
		pool, err := testDB.TracedPool(ctx, capture)
		require.NoError(t, err)
		defer pool.Close()
		written, moved, err := store.New(pool).FlushWorkerLiveness(ctx, "gw-1", livenessOf(project, ids...))
		require.NoError(t, err)
		require.Len(t, written, count)
		require.Empty(t, moved)

		capture.mu.Lock()
		sqlText, args := capture.sql, capture.args
		capture.mu.Unlock()
		require.NotEmpty(t, sqlText)
		var planJSON []byte
		require.NoError(t, testDB.Pool.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON) "+sqlText, args...).Scan(&planJSON))
		var plans []struct {
			Plan map[string]any `json:"Plan"`
		}
		require.NoError(t, json.Unmarshal(planJSON, &plans))
		assert.Less(t, rowsDropped(plans[0].Plan), float64(10*count), string(planJSON))
	})
}

// rowsDropped is how many rows or pairs of rows the nodes of a plan read and threw away.
func rowsDropped(node map[string]any) float64 {
	loops, _ := node["Actual Loops"].(float64)
	var dropped float64
	for _, key := range []string{"Rows Removed by Join Filter", "Rows Removed by Filter"} {
		removed, _ := node[key].(float64)
		dropped += removed * max(loops, 1)
	}
	children, _ := node["Plans"].([]any)
	for _, child := range children {
		if plan, ok := child.(map[string]any); ok {
			dropped += rowsDropped(plan)
		}
	}
	return dropped
}
