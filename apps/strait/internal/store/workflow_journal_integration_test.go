//go:build integration

package store_test

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// journalDB is a database of its own with one workflow of one version. Registration and run rows are written
// directly: this test is about the journal, not about how a run is made.
type journalDB struct {
	*testutil.TestDB

	q        *store.Queries
	project  string
	workflow string
	version  string
}

func newJournalDB(t *testing.T) *journalDB {
	t.Helper()
	ctx := t.Context()
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "store-workflow-journal")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.WithoutCancel(ctx)) })
	q := store.New(db.Pool)
	j := &journalDB{TestDB: db, q: q}
	j.project, j.workflow, j.version = j.register(t)
	return j
}

func (j *journalDB) register(t *testing.T) (project, workflow, version string) {
	t.Helper()
	ctx := t.Context()
	project, workflow, version = newID(), newID(), newID()
	require.NoError(t, j.q.CreateProject(ctx, &domain.Project{ID: project, OrgID: "org-journal", Name: "journal"}))
	_, err := j.Pool.Exec(ctx, `
		WITH w AS (INSERT INTO workflows (id, project_id, slug) VALUES ($2, $1, 'checkout'))
		INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name, max_attempts,
			dispatch_mode, queue_name, protocol_version)
		VALUES ($3, $1, $2, 'v1', sha256('v1'::bytea), 'checkout', 3, 'worker', 'default', '1.0')`,
		project, workflow, version)
	require.NoError(t, err)
	_, err = j.Pool.Exec(ctx, `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, workflow, version)
	require.NoError(t, err)
	return project, workflow, version
}

// running writes a workflow run that a claim holds, with its open attempt, and returns its id and claim.
func (j *journalDB) running(t *testing.T, project, workflow, version string) (string, int64) {
	t.Helper()
	id := newID()
	_, err := j.Pool.Exec(t.Context(), `
		WITH r AS (
			INSERT INTO runs (id, project_id, kind, definition_id, version_id, state, attempt, max_attempts,
				ready_generation, started_at, dispatch_mode)
			VALUES ($1, $2, 'workflow', $3, $4, 'running', 1, 3, 7, now(), 'worker')
		)
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, heartbeat_at, lease_duration)
		VALUES ($1, $2, 1, 7, now(), interval '1 minute')`, id, project, workflow, version)
	require.NoError(t, err)
	return id, 7
}

func stepWrite(name string, result string) store.WorkflowStepWrite {
	return store.WorkflowStepWrite{
		Key: domain.StepKey("", name, 0), Name: name, Type: string(domain.StepTypeRun), State: "completed", Attempt: 1,
		Result: json.RawMessage(result),
	}
}

func (j *journalDB) save(runID string, claim int64, met int, steps ...store.WorkflowStepWrite) store.WorkflowSave {
	return store.WorkflowSave{RunID: runID, ProjectID: j.project, Attempt: 1, Claim: claim, Met: met, MaxSteps: 1000, Steps: steps}
}

func (j *journalDB) saveOne(t *testing.T, save store.WorkflowSave) store.WorkflowSaveAnswer {
	t.Helper()
	answers, err := j.q.SaveWorkflowSteps(t.Context(), []store.WorkflowSave{save})
	require.NoError(t, err)
	require.Len(t, answers, 1)
	return answers[0]
}

// The first save of a step writes its row; the same step again, even with another result, gets the saved row and
// the bytes the first save sent, so a call that lost its answer goes on with what the journal holds (WFL-011,
// WFL-021).
func TestSaveWorkflowSteps_FirstSaveWins_WFL011_WFL021(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	run, claim := j.running(t, j.project, j.workflow, j.version)

	first := j.saveOne(t, j.save(run, claim, 0, stepWrite("charge", `{"id": 1,  "b":2}`)))
	require.Equal(t, store.WorkflowSaved, first.Verdict)
	require.Len(t, first.Steps, 1)
	assert.True(t, first.Steps[0].Fresh)

	again := j.saveOne(t, j.save(run, claim, -1, stepWrite("charge", `{"id":2}`)))
	require.Equal(t, store.WorkflowSaved, again.Verdict)
	assert.False(t, again.Steps[0].Fresh)
	assert.Equal(t, `{"id": 1,  "b":2}`, string(again.Steps[0].Result), "the exact bytes of the first save")
}

// A save from a claim that is not the run's any more, or for a run that ended, saves nothing and says which
// (specs/workflowcall, rule 1). A save that met another journal than the one there is code that changed.
func TestSaveWorkflowSteps_ClaimCheck(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	run, claim := j.running(t, j.project, j.workflow, j.version)
	require.Equal(t, store.WorkflowSaved, j.saveOne(t, j.save(run, claim, 0, stepWrite("a", `1`))).Verdict)

	assert.Equal(t, store.WorkflowClaimLost, j.saveOne(t, j.save(run, claim-1, -1, stepWrite("b", `1`))).Verdict)
	assert.Equal(t, store.WorkflowCodeChanged, j.saveOne(t, j.save(run, claim, 5, stepWrite("c", `1`))).Verdict)

	tight := j.save(run, claim, -1, stepWrite("d", `1`))
	tight.MaxSteps = 1
	assert.Equal(t, store.WorkflowTooManySteps, j.saveOne(t, tight).Verdict)

	_, err := j.Pool.Exec(t.Context(), `
		WITH a AS (UPDATE run_attempts SET outcome = 'succeeded', finished_at = now() WHERE run_id = $1)
		UPDATE runs SET state = 'completed', finished_at = now() WHERE id = $1`, run)
	require.NoError(t, err)
	assert.Equal(t, store.WorkflowRunEnded, j.saveOne(t, j.save(run, claim, -1, stepWrite("e", `1`))).Verdict)
}

// Two saves of the same step in one group write one row, and both callers get that row (WFL-022, and
// specs/groupcommit: the same key twice in one batch is one row).
func TestSaveWorkflowSteps_SameKeyInOneGroup_WFL022(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	run, claim := j.running(t, j.project, j.workflow, j.version)

	answers, err := j.q.SaveWorkflowSteps(t.Context(), []store.WorkflowSave{
		j.save(run, claim, -1, stepWrite("send", `"first"`)),
		j.save(run, claim, -1, stepWrite("send", `"second"`)),
	})
	require.NoError(t, err)
	require.Len(t, answers, 2)
	fresh := 0
	for _, a := range answers {
		require.Equal(t, store.WorkflowSaved, a.Verdict)
		if a.Steps[0].Fresh {
			fresh++
			// A fresh row is the one the caller sent: the answer does not send its result back.
			continue
		}
		assert.Equal(t, `"first"`, string(a.Steps[0].Result), "the second caller gets the row the first one wrote")
	}
	assert.Equal(t, 1, fresh)
	var rows int
	require.NoError(t, j.Pool.QueryRow(t.Context(), `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, run).Scan(&rows))
	assert.Equal(t, 1, rows)
}

// A save names its project and is refused in any other: the attempt row of a run of project B is not found from
// project A, and the journal of B reads as empty from A (WFL-027). The journal of a run reads whole, in the order
// of its step keys, which is what the page cursor is (WFL-026).
func TestWorkflowJournal_TenantAndOrder_WFL026_WFL027(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	run, claim := j.running(t, j.project, j.workflow, j.version)
	for _, name := range []string{"one", "two", "three"} {
		require.Equal(t, store.WorkflowSaved, j.saveOne(t, j.save(run, claim, -1, stepWrite(name, `1`))).Verdict)
	}

	page, err := j.q.ReadWorkflowJournal(t.Context(), scopedProject(j.project), run, uuid.Nil, 1<<20)
	require.NoError(t, err)
	require.Len(t, page.Rows, 3)
	assert.ElementsMatch(t, []string{"one", "two", "three"}, []string{page.Rows[0].Name, page.Rows[1].Name, page.Rows[2].Name})
	for i := 1; i < len(page.Rows); i++ {
		assert.Negative(t, bytes.Compare(page.Rows[i-1].Key[:], page.Rows[i].Key[:]), "key order")
	}

	otherProject, otherWorkflow, otherVersion := j.register(t)
	other, otherClaim := j.running(t, otherProject, otherWorkflow, otherVersion)
	cross := j.save(other, otherClaim, -1, stepWrite("steal", `1`))
	assert.Equal(t, store.WorkflowClaimLost, j.saveOne(t, cross).Verdict, "project A cannot save into a run of B")

	page, err = j.q.ReadWorkflowJournal(t.Context(), scopedProject(otherProject), run, uuid.Nil, 1<<20)
	require.NoError(t, err)
	assert.Empty(t, page.Rows, "project B reads nothing of a run of A")
}

// A call that ends with the run asleep gives its open attempt the new claim number, so a save from that call that
// arrives late is refused: before the fix it matched the attempt row and wrote into a sleeping run.
func TestEndWorkflowCall_WaitingRaisesTheClaim(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	run, claim := j.running(t, j.project, j.workflow, j.version)

	move, err := j.q.EndWorkflowCall(t.Context(), scopedProject(j.project), store.WorkflowCallEnd{RunID: run, Attempt: 1, Claim: claim},
		func(state store.WorkflowCallState) store.WorkflowCallMove {
			require.True(t, state.Held)
			return store.WorkflowCallMove{To: domain.RunStateWaiting}
		})
	require.NoError(t, err)
	require.Equal(t, domain.RunStateWaiting, move.To)

	var runClaim, attemptClaim int64
	require.NoError(t, j.Pool.QueryRow(t.Context(), `
		SELECT r.ready_generation, a.claim_generation FROM runs r JOIN run_attempts a ON a.run_id = r.id
		WHERE r.id = $1 AND a.outcome IS NULL`, run).Scan(&runClaim, &attemptClaim))
	assert.Equal(t, runClaim, attemptClaim)
	assert.Greater(t, runClaim, claim)
	assert.NotEqual(t, store.WorkflowSaved, j.saveOne(t, j.save(run, claim, -1, stepWrite("late", `1`))).Verdict)
}

// A call that ends the run closes its open attempt in the same transaction as the move.
func TestEndWorkflowCall_EndClosesTheAttempt(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	run, claim := j.running(t, j.project, j.workflow, j.version)
	_, err := j.q.EndWorkflowCall(t.Context(), scopedProject(j.project), store.WorkflowCallEnd{RunID: run, Attempt: 1, Claim: claim},
		func(store.WorkflowCallState) store.WorkflowCallMove {
			return store.WorkflowCallMove{To: domain.RunStateCompleted, Result: json.RawMessage(`{"ok":true}`)}
		})
	require.NoError(t, err)
	var state string
	var open int
	require.NoError(t, j.Pool.QueryRow(t.Context(), `
		SELECT r.state, (SELECT count(*) FROM run_attempts a WHERE a.run_id = r.id AND a.outcome IS NULL)
		FROM runs r WHERE r.id = $1`, run).Scan(&state, &open))
	assert.Equal(t, "completed", state)
	assert.Zero(t, open)
}
