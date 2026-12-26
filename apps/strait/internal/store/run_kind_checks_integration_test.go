//go:build integration

package store_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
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
			for _, undo := range append(domain.UndoStates(), domain.UndoNone) {
				name := fmt.Sprintf("%s %s undo=%q", kind, state, undo)
				indexState, refusedBy := insert(kind, state, undo)
				switch {
				case !slices.Contains(domain.RunStatesOf(kind), state):
					assert.Equal(t, runRulesCheck, refusedBy, name)
				case domain.CheckRunUndo(kind, state, undo) != nil:
					assert.Equal(t, runRulesCheck, refusedBy, name)
				default:
					assert.Empty(t, refusedBy, name)
					assert.Equal(t, domain.RunIndexState(kind, state), indexState, name)
				}
			}
		}
	}
}

// runRulesCheck is the one CHECK of runs. It calls run_rules_hold, which holds every rule of a row.
const runRulesCheck = "runs_rules_check"

// The database must refuse every row that breaks a rule of runs, and no other. Each case is a row that
// is right but for the columns it names.
func TestRunRules_MatchTheDomain(t *testing.T) {
	ctx := context.Background()
	projectID := testutil.ID("run-rules")
	job := mustCreateJob(t, ctx, store.New(testDB.Pool), projectID)

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { assert.NoError(t, tx.Rollback(ctx)) }()

	// refusedBy inserts a run with the given columns and reports the check that refused it, and then
	// moves a right run to the same values, because an update has to be refused like an insert.
	refusedBy := func(columns map[string]any) string {
		t.Helper()
		row := map[string]any{"project_id": projectID, "definition_id": job.ID}
		maps.Copy(row, columns)
		names := slices.Sorted(maps.Keys(row))
		args := make([]any, len(names))
		places := make([]string, len(names))
		sets := make([]string, len(names))
		for i, name := range names {
			args[i] = row[name]
			places[i] = fmt.Sprintf("$%d", i+1)
			sets[i] = name + " = " + places[i]
		}
		try := func(sql string) string {
			err := pgx.BeginFunc(ctx, tx, func(savepoint pgx.Tx) error {
				_, err := savepoint.Exec(ctx, sql, args...)
				return err
			})
			if refused, ok := errors.AsType[*pgconn.PgError](err); ok {
				assert.Equal(t, "23514", refused.Code, "%v: %v", columns, err)
				return refused.ConstraintName
			}
			require.NoError(t, err)
			return ""
		}
		inserted := try("INSERT INTO runs (" + strings.Join(names, ", ") + ") VALUES (" + strings.Join(places, ", ") + ")")

		right := newID()
		_, err := tx.Exec(ctx, `INSERT INTO runs (id, project_id, definition_id) VALUES ($1, $2, $3)`, right, projectID, job.ID)
		require.NoError(t, err)
		updated := try("UPDATE runs SET " + strings.Join(sets, ", ") + " WHERE id = '" + right + "'")
		assert.Equal(t, inserted, updated, "insert and update of %v", columns)
		return inserted
	}

	t.Run("the failure reason belongs to the state", func(t *testing.T) {
		for _, state := range domain.RunStates() {
			for _, reason := range append(domain.FailureReasons(), domain.FailureReasonNone) {
				columns := map[string]any{"state": string(state)}
				if reason != domain.FailureReasonNone {
					columns["failure_reason"] = string(reason)
				}
				want := ""
				if domain.CheckRunFailureReason(state, reason) != nil {
					want = runRulesCheck
				}
				assert.Equal(t, want, refusedBy(columns), "%s %q", state, reason)
			}
		}
	})

	for _, tc := range []struct {
		name    string
		columns map[string]any
		refused bool
	}{
		{"an unknown state", map[string]any{"state": "executing"}, true},
		{"an unknown state with a reason", map[string]any{"state": "crashed", "failure_reason": "crash"}, true},
		{"an unknown state of a pipeline run", map[string]any{"kind": "pipeline", "state": "pending"}, true},
		{"an empty state", map[string]any{"state": ""}, true},
		{"an unknown reason", map[string]any{"state": "failed", "failure_reason": "transient"}, true},
		{"an unknown reason of a dead letter", map[string]any{"state": "dead_letter", "failure_reason": "transient"}, true},
		{"an unknown kind", map[string]any{"kind": "cron"}, true},
		{"an unknown undo state", map[string]any{"kind": "pipeline", "state": "canceled", "undo_state": "paused"}, true},
		{"an undo of a job run", map[string]any{"state": "canceled", "undo_state": "done"}, true},
		{"an unknown dispatch mode", map[string]any{"dispatch_mode": "grpc"}, true},
		{"the worker dispatch mode", map[string]any{"dispatch_mode": "worker"}, false},
		{"a job run without a definition", map[string]any{"definition_id": nil}, true},
		{"a pipeline run without a definition", map[string]any{"kind": "pipeline", "state": "running", "definition_id": nil}, true},
		{"an external run without a definition", map[string]any{"kind": "external", "definition_id": nil}, false},
		{"a payload in both places", map[string]any{"payload": `{}`, "payload_ref": `{}`}, true},
		{"a payload in object storage", map[string]any{"payload_ref": `{}`}, false},
		{"a result in both places", map[string]any{"result": `{}`, "result_ref": `{}`}, true},
		{"a result in object storage", map[string]any{"payload": `{}`, "result_ref": `{}`}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := ""
			if tc.refused {
				want = runRulesCheck
			}
			assert.Equal(t, want, refusedBy(tc.columns))
		})
	}
}

// Postgres plans every CHECK of runs again for each statement that writes a run: eleven of them were a
// sixth of the database time of a run. A new rule goes into run_rules_hold.
func TestRuns_HasOneCheck(t *testing.T) {
	rows, err := testDB.Pool.Query(context.Background(), `
		SELECT conname || CASE WHEN convalidated THEN '' ELSE ' is not valid' END
		FROM pg_constraint WHERE conrelid = 'runs'::regclass AND contype = 'c'`)
	require.NoError(t, err)
	checks, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	assert.Equal(t, []string{runRulesCheck}, checks)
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
