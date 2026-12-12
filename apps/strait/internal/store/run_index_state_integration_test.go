//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// Queued and running runs share one index_state, so a list by state must still tell them apart, and
// every other state must read the same in both columns.
func TestRunIndexState_ListsEachStateAlone(t *testing.T) {
	ctx := context.Background()
	require.NoError(t, testDB.CleanTables(ctx))
	q := store.New(testDB.Pool)
	projectID := testutil.ID("run-index-state")
	job := mustCreateJob(t, ctx, q, projectID)
	scope, err := store.NewProjectScope(projectID)
	require.NoError(t, err)

	ids := map[domain.RunStateName]string{}
	for _, state := range domain.RunStates() {
		id, indexState := newID(), ""
		require.NoError(t, testDB.Pool.QueryRow(ctx, `
			INSERT INTO runs (id, project_id, definition_id, state, failure_reason)
			VALUES ($1, $2, $3, $4::text, CASE WHEN $4::text IN ('failed', 'dead_letter') THEN 'job_error' END)
			RETURNING index_state`, id, projectID, job.ID, string(state)).Scan(&indexState), state)
		ids[state] = id
		if state == domain.RunStateRunning {
			_, err := testDB.Pool.Exec(ctx, `
				INSERT INTO run_slots (run_id, project_id, definition_id, queue_name) VALUES ($1, $2, $3, 'default')`,
				id, projectID, job.ID)
			require.NoError(t, err)
		}

		want := string(state)
		if state == domain.RunStateQueued || state == domain.RunStateRunning {
			want = "active"
		}
		assert.Equal(t, want, indexState, state)
	}

	list := func(filter store.RunListFilter) []string {
		t.Helper()
		filter.Limit = 50
		runs, err := q.ListRunsByProjectScoped(ctx, scope, filter)
		require.NoError(t, err)
		found := make([]string, len(runs))
		for i := range runs {
			found[i] = runs[i].ID
		}
		return found
	}
	for state, id := range ids {
		assert.Equal(t, []string{id}, list(store.RunListFilter{Status: &state}), state)
	}
	assert.ElementsMatch(t, []string{ids[domain.RunStateRunning], ids[domain.RunStateWaiting]},
		list(store.RunListFilter{Statuses: []domain.RunStateName{domain.RunStateRunning, domain.RunStateWaiting}}))
}
