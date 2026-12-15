//go:build integration || crash

package workflows_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// branchDB is a database with one project whose workflow runs are running under claim 1 of attempt 1. Waits
// are written as rows, since the step tools that open them have their own tests: these tests are about who
// decides a group, and what that does to the rows of the other branches.
type branchDB struct {
	pool    *pgxpool.Pool
	url     string
	q       *store.Queries
	project string
}

func newBranchDB(t *testing.T) *branchDB {
	t.Helper()
	ctx := t.Context()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "workflows-branches")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.WithoutCancel(ctx)) })
	b := &branchDB{pool: db.Pool, url: db.ConnStr, q: store.New(db.Pool), project: uuid.NewString()}
	require.NoError(t, b.q.CreateProject(ctx, &domain.Project{ID: b.project, OrgID: "org-branches", Name: "branches"}))
	return b
}

// run writes a running workflow run whose call holds claim 1.
func (b *branchDB) run(t *testing.T) string {
	t.Helper()
	id := uuid.Must(uuid.NewV7()).String()
	_, err := b.pool.Exec(t.Context(), `
		WITH r AS (
			INSERT INTO runs (id, project_id, kind, definition_id, state, created_at, queued_at, started_at)
			VALUES ($1, $2, 'workflow', $3, 'running', now(), now(), now())
		)
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, heartbeat_at, lease_duration)
		VALUES ($1, $2, 1, 1, now(), interval '30 seconds')`, id, b.project, uuid.NewString())
	require.NoError(t, err)
	return id
}

// write is the row of a step.
func write(branch, name string, counter int, kind, state string) store.WorkflowStepWrite {
	return store.WorkflowStepWrite{
		Key: domain.StepKey(branch, name, counter), Branch: branch, Name: name, Counter: counter, Type: kind,
		State: state, Attempt: 1,
	}
}

// decision is the row of a race or an all that names the branch that decided it.
func decision(kind, name, state, by string, result, errorJSON string) store.WorkflowStepWrite {
	w := write("", name, 0, kind, state)
	w.DecidedBy = by
	if result != "" {
		w.Result = json.RawMessage(result)
	}
	if errorJSON != "" {
		w.Error = json.RawMessage(errorJSON)
	}
	return w
}

func (b *branchDB) saveOf(runID string, steps ...store.WorkflowStepWrite) store.WorkflowSave {
	return store.WorkflowSave{RunID: runID, ProjectID: b.project, Attempt: 1, Claim: 1, Met: -1, MaxSteps: 1000, Steps: steps}
}

// save saves the steps as one save of the call of the run, and requires it to be taken.
func (b *branchDB) save(t *testing.T, runID string, steps ...store.WorkflowStepWrite) []store.WorkflowSavedStep {
	t.Helper()
	answers, err := b.q.SaveWorkflowSteps(t.Context(), []store.WorkflowSave{b.saveOf(runID, steps...)})
	require.NoError(t, err)
	require.Equal(t, store.WorkflowSaved, answers[0].Verdict)
	return answers[0].Steps
}

// wait writes an open wait of a step, as the path that opens waits leaves it.
func (b *branchDB) wait(t *testing.T, runID, branch, name, kind string) uuid.UUID {
	t.Helper()
	key := domain.StepKey(branch, name, 0)
	_, err := b.pool.Exec(t.Context(), `
		INSERT INTO workflow_run_steps (run_id, step_key, project_id, counter, saved_claim, branch, name, kind, state)
		VALUES ($1, $2, $3, 0, 1, $4, $5, $6, 'waiting')`, runID, key, b.project, branch, name, kind)
	require.NoError(t, err)
	return key
}

// rows returns the journal of a run by key, as a call reads it.
func (b *branchDB) rows(t *testing.T, runID string) map[uuid.UUID]store.JournalRow {
	t.Helper()
	scope, err := store.NewProjectScope(b.project)
	require.NoError(t, err)
	page, err := b.q.ReadWorkflowJournal(t.Context(), scope, runID, uuid.Nil, 1<<20)
	require.NoError(t, err)
	byKey := make(map[uuid.UUID]store.JournalRow, len(page.Rows))
	for _, row := range page.Rows {
		byKey[row.Key] = row
	}
	return byKey
}

// lost asks the database whether a group around the branch was decided against it.
func (b *branchDB) lost(t *testing.T, runID, branch string) bool {
	t.Helper()
	var lost bool
	require.NoError(t, b.pool.QueryRow(t.Context(), `SELECT workflow_branch_lost($1, $2)`, runID, branch).Scan(&lost))
	return lost
}

// errorType is the type of the saved error of a row.
func errorType(t *testing.T, row store.JournalRow) string {
	t.Helper()
	if row.Error == nil {
		return ""
	}
	var e struct {
		Type string `json:"type"`
	}
	require.NoError(t, json.Unmarshal(row.Error, &e))
	return e.Type
}
