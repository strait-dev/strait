//go:build integration

package store_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// The table must accept exactly the kinds, states and undo states internal/domain allows, and
// compute the index_state domain.RunIndexState predicts. A difference would put a pipeline run in
// the searches for runs an engine claims, or refuse a move the code believes in.
func TestRunKindChecks_MatchTheDomain(t *testing.T) {
	ctx := context.Background()
	projectID := testutil.ID("run-kind-checks")
	job := mustCreateJob(t, ctx, store.New(testDB.Pool), projectID)

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { assert.NoError(t, tx.Rollback(ctx)) }()

	// insert reports the computed index_state, or the name of the check that refused the row.
	insert := func(kind domain.RunKind, state domain.RunStateName, undo domain.UndoState) (indexState, refusedBy string) {
		t.Helper()
		err := pgx.BeginFunc(ctx, tx, func(savepoint pgx.Tx) error {
			return savepoint.QueryRow(ctx, `
				INSERT INTO runs (project_id, definition_id, kind, state, failure_reason, undo_state)
				VALUES ($1, $2, $3, $4::text, CASE WHEN $4::text IN ('failed', 'dead_letter') THEN 'job_error' END, $5)
				RETURNING index_state`, projectID, job.ID, string(kind), string(state), undo).Scan(&indexState)
		})
		if refused, ok := errors.AsType[*pgconn.PgError](err); ok {
			return "", refused.ConstraintName
		}
		require.NoError(t, err)
		return indexState, ""
	}

	for _, kind := range domain.RunKinds() {
		for _, state := range domain.RunStates() {
			for _, undo := range append(domain.UndoStates(), domain.UndoStateNone) {
				name := fmt.Sprintf("%s %s undo=%q", kind, state, undo)
				indexState, refusedBy := insert(kind, state, undo)
				switch {
				case !slices.Contains(domain.RunStatesOf(kind), state):
					assert.Equal(t, "runs_pipeline_check", refusedBy, name)
				case domain.CheckRunUndo(kind, state, undo) != nil:
					assert.Equal(t, "runs_pipeline_check", refusedBy, name)
				default:
					assert.Empty(t, refusedBy, name)
					assert.Equal(t, domain.RunIndexState(kind, state), indexState, name)
				}
			}
		}
	}
}

// A claim writes state, started_at and the claim's own columns. While an index names one of them, in
// its key or its predicate, no claim is a HOT update and each writes an entry in every index of runs.
func TestRunsIndexes_NameNoColumnAClaimWrites(t *testing.T) {
	rows, err := testDB.Pool.Query(context.Background(), `
		SELECT i.relname || ' names ' || a.attname
		FROM pg_index x
		JOIN pg_class i ON i.oid = x.indexrelid
		JOIN pg_depend d ON d.classid = 'pg_class'::regclass AND d.objid = i.oid
			AND d.refclassid = 'pg_class'::regclass AND d.refobjid = x.indrelid AND d.refobjsubid > 0
		JOIN pg_attribute a ON a.attrelid = x.indrelid AND a.attnum = d.refobjsubid
		WHERE x.indrelid = 'runs'::regclass
			AND a.attname IN ('state', 'started_at', 'attempt', 'ready_generation', 'updated_at')`)
	require.NoError(t, err)
	named, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	assert.Empty(t, named)
}
