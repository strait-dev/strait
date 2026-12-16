//go:build integration

package store_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog"
)

// bigValueCopy is specs/bigvalue with owner 2 a copy owner that takes its value: the output of a workflow call,
// or the result of a child in its parent's journal. Value 1 is the one value of the run.
var bigValueCopy = tracelog.Model{
	Spec:   filepath.Join("..", "..", "specs", "bigvalue", "BigValue.tla"),
	Config: filepath.Join("..", "..", "specs", "bigvalue", "BigValueCopy.cfg"),
	Hidden: 3,
}

// valueState reads the row of the value and who refers to it: refs are rows of big_value_refs, copies an owner
// whose reference has none.
func valueState(t *testing.T, j *journalDB, id string, owners [2]string, refers [2]bool, at [2]string) tracelog.State {
	t.Helper()
	refs, copies := map[string]any{"1": 0, "2": 0}, map[string]any{"1": 0, "2": 0}
	state := "none"
	if id != "" {
		require.NoError(t, j.Pool.QueryRow(t.Context(), `SELECT state FROM big_values WHERE id = $1`, id).Scan(&state))
	}
	for i, o := range owners {
		if o == "" || id == "" {
			continue
		}
		var n int
		require.NoError(t, j.Pool.QueryRow(t.Context(),
			`SELECT count(*) FROM big_value_refs WHERE owner_id = $1 AND value_id = $2`, o, id).Scan(&n))
		name := []string{"1", "2"}[i]
		switch {
		case n > 0:
			refs[name] = 1
		case refers[i]:
			copies[name] = 1
		}
	}
	return tracelog.State{
		"row": map[string]any{"1": state}, "refs": refs, "copies": copies,
		"owner": map[string]any{"1": at[0], "2": at[1]},
	}
}

// storedValue reserves a value of the run and marks it stored, as bigvalue.Values.Put does once the bytes are in
// object storage, and records the two steps.
func storedValue(t *testing.T, j *journalDB, log *tracelog.Log, project, run string, idOut *string, see func() tracelog.State) domain.ValueRef {
	t.Helper()
	id := uuid.Must(uuid.NewV7()).String()
	*idOut = id
	sum := sha256.Sum256([]byte(id))
	ctx := store.ProjectScopedContext(t.Context(), project)
	require.NoError(t, store.ReserveBigValue(ctx, j.Pool, store.BigValueReservation{
		ID: id, Run: store.RunValueOwner(project, run), Size: 64, SHA256: sum[:], Grace: time.Hour,
		UploadEnds: time.Minute, MaxUploads: 10, MaxBytes: 1 << 20,
	}))
	require.NoError(t, log.Do("Reserve", func() (tracelog.State, error) { return see(), nil }, 1))
	_, err := j.Pool.Exec(t.Context(), `
		UPDATE big_values SET state = 'stored', sweep_after = now() + interval '1 hour', upload_ends_at = now()
		WHERE id = $1`, id)
	require.NoError(t, err)
	require.NoError(t, log.Do("MarkStored", func() (tracelog.State, error) { return see(), nil }, 1))
	return domain.ValueRef{Key: store.BigValueKey(project, id), Size: 64, SHA256: hex.EncodeToString(sum[:])}
}

// sweep makes the value due if it is not in use and runs one sweep, which must leave a value in use alone.
func sweep(t *testing.T, j *journalDB, id string) {
	t.Helper()
	_, err := j.Pool.Exec(t.Context(),
		`UPDATE big_values SET sweep_after = now() - interval '1 second' WHERE id = $1 AND sweep_after IS NOT NULL`, id)
	require.NoError(t, err)
	_, _, err = store.ClaimDueBigValues(store.PlatformContext(t.Context(), store.PlatformScheduler), j.Pool, 1000, time.Minute)
	require.NoError(t, err)
}

// The output of a workflow call that names a large value makes the run its owner in the transaction that ends the
// run, so a sweep leaves the value alone while the run refers to it. Before the fix decideOutcome wrote output_ref
// into runs.result_ref with no row of big_value_refs, and the sweep deleted the object after the grace
// (specs/bigvalue, BigValueBrokenCopy).
func TestConform_EndWorkflowCall_OutputTakesItsValue(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	run, claim := j.running(t, j.project, j.workflow, j.version, nil)
	var log tracelog.Log
	owners, refers, at := [2]string{"", run}, [2]bool{}, [2]string{"new", "new"}
	var id string
	see := func() tracelog.State { return valueState(t, j, id, owners, refers, at) }
	log.See(see())
	ref := storedValue(t, j, &log, j.project, run, &id, see)

	move, err := j.q.EndWorkflowCall(t.Context(), scopedProject(j.project), store.WorkflowCallEnd{RunID: run, Attempt: 1, Claim: claim},
		func(store.WorkflowCallState) store.WorkflowCallMove {
			return store.WorkflowCallMove{To: domain.RunStateCompleted, ResultRef: &ref}
		})
	require.NoError(t, err)
	require.Equal(t, domain.RunStateCompleted, move.To)
	refers[1], at[1] = true, "here"
	require.NoError(t, log.Do("Take", func() (tracelog.State, error) { return see(), nil }, 2, 1))

	sweep(t, j, id)
	log.See(see())
	var state string
	require.NoError(t, j.Pool.QueryRow(t.Context(), `SELECT state FROM big_values WHERE id = $1`, id).Scan(&state))
	assert.Equal(t, "used", state, "the sweep leaves the output of a run alone")

	tracelog.Conform(t, &log, bigValueCopy)
}

// An output reference under another project's key is refused: the run ends failed with no reference, and nothing
// of the other project is taken.
func TestConform_EndWorkflowCall_OutputOfAnotherProjectIsRefused(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	run, claim := j.running(t, j.project, j.workflow, j.version, nil)
	otherProject, otherWorkflow, otherVersion := j.register(t)
	other, _ := j.running(t, otherProject, otherWorkflow, otherVersion, nil)
	var log tracelog.Log
	var id string
	ref := storedValue(t, j, &log, otherProject, other, &id, func() tracelog.State { return nil })

	move, err := j.q.EndWorkflowCall(t.Context(), scopedProject(j.project), store.WorkflowCallEnd{RunID: run, Attempt: 1, Claim: claim},
		func(store.WorkflowCallState) store.WorkflowCallMove {
			return store.WorkflowCallMove{To: domain.RunStateCompleted, ResultRef: &ref}
		})
	require.NoError(t, err)
	assert.Equal(t, domain.RunStateFailed, move.To)
	var state string
	var resultRef *string
	var refs int
	require.NoError(t, j.Pool.QueryRow(t.Context(), `
		SELECT r.state, r.result_ref::text, (SELECT count(*) FROM big_value_refs x WHERE x.owner_id = r.id)
		FROM runs r WHERE r.id = $1`, run).Scan(&state, &resultRef, &refs))
	assert.Equal(t, "failed", state)
	assert.Nil(t, resultRef)
	assert.Zero(t, refs)
}

// The result of a child that names a large value makes the parent its owner in the transaction that writes the
// parent's journal row. When the child lets the value go, the sweep still leaves it alone. Before the fix
// childResult copied the reference with no row of big_value_refs, and the object went with the child's
// (specs/bigvalue, BigValueBrokenCopy). Owner 1 is the child, owner 2 the parent.
func TestConform_ResolveWorkflowWaits_ChildResultTakesItsValue(t *testing.T) {
	t.Parallel()
	w := newWorkflowWaits(t)
	j := &journalDB{TestDB: w.TestDB, q: w.q, project: w.project}
	parent := w.runningWorkflow(t)
	spec := store.WorkflowWaitSpec{Kind: store.WorkflowWaitInvoke, Invoke: &store.WorkflowInvokeTarget{
		Kind: store.InvokeJob, Slug: w.jobSlug, Input: json.RawMessage(`{}`),
	}}
	answer := w.open(t, parent, 0, waitStepOf("child", domain.StepTypeInvoke, spec))
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	child := answer.Steps[0].ChildRunID
	var waitID string
	require.NoError(t, w.Pool.QueryRow(t.Context(),
		`SELECT id::text FROM workflow_run_waits WHERE run_id = $1 AND child_run_id = $2`, parent, child).Scan(&waitID))
	platform := store.PlatformContext(t.Context(), store.PlatformScheduler)
	require.NoError(t, w.q.RunInTx(platform, func(ctx context.Context, tx *store.Queries) error {
		_, err := tx.StartWorkflowChild(ctx, waitID, nil)
		return err
	}))

	var log tracelog.Log
	owners, refers, at := [2]string{child, parent}, [2]bool{}, [2]string{"new", "new"}
	var id string
	see := func() tracelog.State { return valueState(t, j, id, owners, refers, at) }
	log.See(see())
	ref := storedValue(t, j, &log, w.project, child, &id, see)
	require.NoError(t, store.TakeRunResult(t.Context(), w.Pool, store.RunValueOwner(w.project, child), ref))
	refers[0], at[0] = true, "here"
	require.NoError(t, log.Do("Take", func() (tracelog.State, error) { return see(), nil }, 1, 1))

	encoded, err := json.Marshal(ref)
	require.NoError(t, err)
	require.NoError(t, w.q.RunInTx(platform, func(ctx context.Context, tx *store.Queries) error {
		states, err := tx.LockWorkflowRuns(ctx, []string{parent})
		if err != nil {
			return err
		}
		_, err = tx.ResolveWorkflowWaits(ctx, states, []store.WorkflowWaitResult{{
			WaitID: waitID, RunID: parent, WaitState: store.WorkflowWaitResolved, FromRunID: child,
			StepState: store.StepStateCompleted, ResultRef: encoded,
		}})
		return err
	}))
	refers[1], at[1] = true, "here"
	require.NoError(t, log.Do("Take", func() (tracelog.State, error) { return see(), nil }, 2, 1))

	require.NoError(t, store.ReleaseBigValues(platform, w.Pool, store.RunValueOwner(w.project, child)))
	refers[0], at[0] = false, "deleted"
	require.NoError(t, log.Do("DeleteOwner", func() (tracelog.State, error) { return see(), nil }, 1))

	sweep(t, j, id)
	log.See(see())
	var state, rowRef string
	require.NoError(t, w.Pool.QueryRow(t.Context(), `
		SELECT v.state, s.result_ref::text FROM big_values v, workflow_run_steps s
		WHERE v.id = $1 AND s.run_id = $2`, id, parent).Scan(&state, &rowRef))
	assert.Equal(t, "used", state, "the parent still refers to the value")
	assert.JSONEq(t, string(encoded), rowRef)

	tracelog.Conform(t, &log, bigValueCopy)
}

// resultRefSave is a save of one completed step whose result is the value under ref.
func resultRefSave(t *testing.T, project, run string, claim int64, name string, ref domain.ValueRef) store.WorkflowSave {
	t.Helper()
	encoded, err := json.Marshal(ref)
	require.NoError(t, err)
	return store.WorkflowSave{
		RunID: run, ProjectID: project, Attempt: 1, Claim: claim, Met: -1, MaxSteps: 1000,
		Steps: []store.WorkflowStepWrite{{
			Key: domain.StepKey("", name, 0), Name: name, Type: "run", State: store.StepStateCompleted, Attempt: 1,
			ResultRef: encoded,
		}},
	}
}

// A step whose result is a large value the run uploaded makes the run its owner in the transaction that writes the
// journal row, so a sweep leaves the value alone while the journal refers to it, and a repeat of the save takes
// nothing more (specs/bigvalue, Take; owner 2 is the run).
func TestConform_SaveWorkflowSteps_ResultRefTakesItsValue(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	run, claim := j.running(t, j.project, j.workflow, j.version, nil)
	var log tracelog.Log
	owners, refers, at := [2]string{"", run}, [2]bool{}, [2]string{"new", "new"}
	var id string
	see := func() tracelog.State { return valueState(t, j, id, owners, refers, at) }
	log.See(see())
	ref := storedValue(t, j, &log, j.project, run, &id, see)

	t.Run("WFL-048 the save of a step result over 256 KB keeps the reference and takes the value", func(t *testing.T) {
		answer, err := j.q.SaveWorkflowStepsTakingValues(t.Context(), resultRefSave(t, j.project, run, claim, "big", ref))
		require.NoError(t, err)
		require.Equal(t, store.WorkflowSaved, answer.Verdict)
		require.Len(t, answer.Steps, 1)
		assert.True(t, answer.Steps[0].Fresh)
		refers[1], at[1] = true, "here"
		require.NoError(t, log.Do("Take", func() (tracelog.State, error) { return see(), nil }, 2, 1))

		var rowRef string
		var inline *string
		require.NoError(t, j.Pool.QueryRow(t.Context(), `
			SELECT result_ref::text, result::text FROM workflow_run_steps WHERE run_id = $1 AND step_key = $2`,
			run, domain.StepKey("", "big", 0)).Scan(&rowRef, &inline))
		var stored domain.ValueRef
		require.NoError(t, json.Unmarshal([]byte(rowRef), &stored))
		assert.Equal(t, ref, stored, "the row keeps the key, size and hash of the value")
		assert.Nil(t, inline)
	})

	t.Run("WFL-051 a repeat of the save gets the saved reference back", func(t *testing.T) {
		answer, err := j.q.SaveWorkflowStepsTakingValues(t.Context(), resultRefSave(t, j.project, run, claim, "big", ref))
		require.NoError(t, err)
		require.Equal(t, store.WorkflowSaved, answer.Verdict)
		assert.False(t, answer.Steps[0].Fresh)
		var back domain.ValueRef
		require.NoError(t, json.Unmarshal(answer.Steps[0].ResultRef, &back))
		assert.Equal(t, ref, back)
		log.See(see())
	})

	sweep(t, j, id)
	log.See(see())
	var state string
	require.NoError(t, j.Pool.QueryRow(t.Context(), `SELECT state FROM big_values WHERE id = $1`, id).Scan(&state))
	assert.Equal(t, "used", state, "the sweep leaves the result of a step alone")

	tracelog.Conform(t, &log, bigValueCopy)
}

// A step result that names a value the run cannot use saves nothing and takes nothing: a key under which nothing
// was stored, a value of another project or of another run of the same project, and a reference with another hash
// than was stored.
func TestSaveWorkflowSteps_ResultRefRefused_WFL048(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	run, claim := j.running(t, j.project, j.workflow, j.version, nil)
	otherRun, _ := j.running(t, j.project, j.workflow, j.version, nil)
	otherProject, otherWorkflow, otherVersion := j.register(t)
	foreignRun, _ := j.running(t, otherProject, otherWorkflow, otherVersion, nil)
	var log tracelog.Log
	var ownID, siblingID, foreignID string
	own := storedValue(t, j, &log, j.project, run, &ownID, func() tracelog.State { return nil })
	sibling := storedValue(t, j, &log, j.project, otherRun, &siblingID, func() tracelog.State { return nil })
	foreign := storedValue(t, j, &log, otherProject, foreignRun, &foreignID, func() tracelog.State { return nil })
	otherHash := own
	otherHash.SHA256 = sibling.SHA256

	for name, ref := range map[string]domain.ValueRef{
		"WFL-048 a missing value is refused":                          {Key: store.BigValueKey(j.project, newID()), Size: 64, SHA256: own.SHA256},
		"WFL-048 a value of another project is refused":               {Key: foreign.Key, Size: foreign.Size, SHA256: foreign.SHA256},
		"WFL-048 a value of another project under this project's key": {Key: store.BigValueKey(j.project, foreignID), Size: 64, SHA256: foreign.SHA256},
		"WFL-048 a value of another run of the project is refused":    sibling,
		"WFL-048 a reference with another hash is refused":            otherHash,
	} {
		t.Run(name, func(t *testing.T) {
			answer, err := j.q.SaveWorkflowStepsTakingValues(t.Context(), resultRefSave(t, j.project, run, claim, "big", ref))
			require.NoError(t, err)
			assert.Equal(t, store.WorkflowValueMissing, answer.Verdict)
			var rows, refs int
			require.NoError(t, j.Pool.QueryRow(t.Context(), `
				SELECT (SELECT count(*) FROM workflow_run_steps WHERE run_id = $1),
					(SELECT count(*) FROM big_value_refs WHERE owner_id = $1)`, run).Scan(&rows, &refs))
			assert.Zero(t, rows, "nothing is saved")
			assert.Zero(t, refs, "nothing is taken")
		})
	}
}
