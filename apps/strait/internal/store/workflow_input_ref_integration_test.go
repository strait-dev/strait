//go:build integration

package store_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog"
)

// bigValueInvoke is specs/bigvalue with owner 1 the run that opens an invoke with an input it uploaded, owner 2 the
// child the start creates, and owner 3 a copy owner the test leaves alone.
var bigValueInvoke = tracelog.Model{
	Spec:   filepath.Join("..", "..", "specs", "bigvalue", "BigValue.tla"),
	Config: filepath.Join("..", "..", "specs", "bigvalue", "BigValueInvoke.cfg"),
	Hidden: 3,
}

// uploadedValue reserves a value as an upload of run and marks it stored, as bigvalue.Values.Put does once the
// bytes are in object storage. The size is that of a value over the inline limit.
func uploadedValue(t *testing.T, db *pgxpool.Pool, project, run string) (ref domain.ValueRef, valueID string) {
	t.Helper()
	id := uuid.Must(uuid.NewV7()).String()
	sum := sha256.Sum256([]byte(id))
	size := int64(domain.InlineValueLimit + 1)
	ctx := store.ProjectScopedContext(t.Context(), project)
	require.NoError(t, store.ReserveBigValue(ctx, db, store.BigValueReservation{
		ID: id, Run: store.RunValueOwner(project, run), Size: size, SHA256: sum[:], Grace: time.Hour,
		UploadEnds: time.Minute, MaxUploads: 10, MaxBytes: 1 << 30,
	}))
	_, err := db.Exec(t.Context(), `
		UPDATE big_values SET state = 'stored', sweep_after = now() + interval '1 hour', upload_ends_at = now()
		WHERE id = $1`, id)
	require.NoError(t, err)
	return domain.ValueRef{Key: store.BigValueKey(project, id), Size: size, SHA256: hex.EncodeToString(sum[:])}, id
}

// sweepValues makes every value of the project that no owner holds due and runs one sweep.
func sweepValues(t *testing.T, db *pgxpool.Pool, project string) {
	t.Helper()
	_, err := db.Exec(t.Context(), `
		UPDATE big_values SET sweep_after = now() - interval '1 second', upload_ends_at = now() - interval '1 second'
		WHERE project_id = $1 AND sweep_after IS NOT NULL`, project)
	require.NoError(t, err)
	_, _, err = store.ClaimDueBigValues(store.PlatformContext(t.Context(), store.PlatformScheduler), db, 1000, time.Minute)
	require.NoError(t, err)
}

func valueRowState(t *testing.T, db store.DBTX, id string) string {
	t.Helper()
	var state string
	require.NoError(t, db.QueryRow(t.Context(), `SELECT state FROM big_values WHERE id = $1`, id).Scan(&state))
	return state
}

func ownsValue(t *testing.T, db store.DBTX, owner, value string) bool {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRow(t.Context(),
		`SELECT count(*) FROM big_value_refs WHERE owner_kind = 'run' AND owner_id = $1 AND value_id = $2`, owner, value).Scan(&n))
	return n == 1
}

// payloadOf reads the input columns of a run: the inline payload and the reference.
func payloadOf(t *testing.T, db store.DBTX, run string) (payload, ref *string) {
	t.Helper()
	require.NoError(t, db.QueryRow(t.Context(), `SELECT payload::text, payload_ref::text FROM runs WHERE id = $1`, run).
		Scan(&payload, &ref))
	return payload, ref
}

func refOf(t *testing.T, raw *string) domain.ValueRef {
	t.Helper()
	require.NotNil(t, raw)
	var ref domain.ValueRef
	require.NoError(t, json.Unmarshal([]byte(*raw), &ref))
	return ref
}

func invokeWithInput(target, slug string, ref domain.ValueRef) store.WorkflowWaitStep {
	return waitStepOf("child", domain.StepTypeInvoke, store.WorkflowWaitSpec{
		Kind:   store.WorkflowWaitInvoke,
		Invoke: &store.WorkflowInvokeTarget{Kind: target, Slug: slug, InputRef: &ref},
	})
}

// startInvokeChild runs the start of the child of the run's one invoke wait, as its timer does.
func (w *workflowWaits) startInvokeChild(t *testing.T, run string) store.WorkflowChildStart {
	t.Helper()
	var waitID string
	require.NoError(t, w.Pool.QueryRow(t.Context(),
		`SELECT id::text FROM workflow_run_waits WHERE run_id = $1 AND kind = 'invoke'`, run).Scan(&waitID))
	return w.startChild(t, waitID)
}

// currentWorkflow writes a workflow of the project with a current version that HTTP calls serve, and returns its
// id and slug.
func (w *workflowWaits) currentWorkflow(t *testing.T) (id, slug string) {
	t.Helper()
	id, version, endpoint := newID(), newID(), newID()
	slug = "wf-" + id
	_, err := w.Pool.Exec(t.Context(), `
		WITH e AS (INSERT INTO workflow_endpoints (id, project_id, url, signing_secret)
		           VALUES ($4, $1, 'https://example.com/workflows', 'secret')),
		     f AS (INSERT INTO workflows (id, project_id, slug) VALUES ($2, $1, $5)),
		     v AS (INSERT INTO workflow_versions (id, project_id, workflow_id, code_version, definition_hash, name,
		               max_attempts, dispatch_mode, endpoint_id, queue_name, protocol_version)
		           VALUES ($3, $1, $2, 'v1', sha256('v1'::bytea), 'wf', 3, 'http', $4, 'default', '1.0'))
		SELECT 1`, w.project, id, version, endpoint, slug)
	require.NoError(t, err)
	_, err = w.Pool.Exec(t.Context(), `UPDATE workflows SET current_version_id = $2 WHERE id = $1`, id, version)
	require.NoError(t, err)
	return id, slug
}

// WFL-006: the input of an invoke over the inline limit travels as a reference the parent uploaded. The opening makes
// the parent its owner, in the transaction that writes the wait, so a sweep leaves the value alone however late the
// timer starts the child; the start makes the child an owner too and gives it the reference as its payload_ref.
// Recorded against specs/bigvalue, BigValueInvoke: OpenInvoke, then StartChild.
func TestConform_WFL006_InvokeInputTakenAtOpenAndByTheChild(t *testing.T) {
	w := newWorkflowWaits(t)
	run := w.runningWorkflow(t)
	var log tracelog.Log
	var id string
	refs, owner, pending := map[string]any{"1": 0, "2": 0, "3": 0}, map[string]any{"1": "new", "2": "new", "3": "new"}, 0
	var child string
	see := func() tracelog.State {
		row := "none"
		if id != "" {
			row = valueRowState(t, w.Pool, id)
			refs["1"] = 0
			if ownsValue(t, w.Pool, run, id) {
				refs["1"] = 1
			}
			refs["2"] = 0
			if child != "" && ownsValue(t, w.Pool, child, id) {
				refs["2"] = 1
			}
		}
		return tracelog.State{
			"row": map[string]any{"1": row}, "refs": maps.Clone(refs), "copies": map[string]any{"1": 0, "2": 0, "3": 0},
			"owner": maps.Clone(owner), "pending": pending,
		}
	}
	log.See(see())
	ref, valueID := uploadedValue(t, w.Pool, w.project, run)
	id = valueID
	require.NoError(t, log.Do("Reserve", func() (tracelog.State, error) {
		return tracelog.State{"row": map[string]any{"1": "uploading"}}, nil
	}, 1))
	require.NoError(t, log.Do("MarkStored", func() (tracelog.State, error) { return see(), nil }, 1))

	answer := w.open(t, run, 0, invokeWithInput(store.InvokeJob, w.jobSlug, ref))
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	require.Len(t, answer.Steps, 1)
	assert.Equal(t, store.StepStateWaiting, answer.Steps[0].State)
	assert.True(t, ownsValue(t, w.Pool, run, id), "the opening makes the parent an owner")
	owner["1"], pending = "here", 1
	require.NoError(t, log.Do("OpenInvoke", func() (tracelog.State, error) { return see(), nil }, 1))

	var invoke string
	require.NoError(t, w.Pool.QueryRow(t.Context(),
		`SELECT invoke::text FROM workflow_run_waits WHERE run_id = $1 AND kind = 'invoke'`, run).Scan(&invoke))
	var target store.WorkflowInvokeTarget
	require.NoError(t, json.Unmarshal([]byte(invoke), &target))
	require.NotNil(t, target.InputRef)
	assert.Equal(t, ref, *target.InputRef, "the wait keeps the reference for the start")
	assert.Nil(t, target.Input)

	// The grace of the upload passes before the timer starts the child: the parent's row keeps the value.
	sweepValues(t, w.Pool, w.project)
	assert.Equal(t, "used", valueRowState(t, w.Pool, id))
	log.See(see())

	start := w.startInvokeChild(t, run)
	require.True(t, start.Started)
	child = start.ChildRunID
	payload, rawRef := payloadOf(t, w.Pool, child)
	assert.Nil(t, payload, "the child keeps no inline copy")
	assert.Equal(t, ref, refOf(t, rawRef))
	assert.True(t, ownsValue(t, w.Pool, child, id), "the start makes the child an owner")
	owner["2"], pending = "here", 0
	require.NoError(t, log.Do("StartChild", func() (tracelog.State, error) { return see(), nil }))

	// The child can read its input as a run that owns it, which the value routes ask.
	got, err := store.LookupBigValue(store.ProjectScopedContext(t.Context(), w.project), w.Pool,
		store.RunValueOwner(w.project, child), ref.Key)
	require.NoError(t, err)
	assert.Equal(t, ref, got)

	// The parent goes; the child still holds the value.
	_, err = w.Pool.Exec(t.Context(), `DELETE FROM big_value_refs WHERE owner_id = $1`, run)
	require.NoError(t, err)
	sweepValues(t, w.Pool, w.project)
	assert.True(t, ownsValue(t, w.Pool, child, id))
	assert.NotEqual(t, "deleting", valueRowState(t, w.Pool, id))

	tracelog.Conform(t, &log, bigValueInvoke)
}

// WFL-006, WFL-056: an invoke whose input_ref names a value the run cannot use is refused as a save of such a result
// is, value_missing, and writes nothing: a value another run uploaded, one of another project, one with another size,
// and one that is gone.
func TestWFL006_WFL056_AnInvokeInputTheRunCannotUseIsRefused(t *testing.T) {
	w := newWorkflowWaits(t)
	other := w.runningWorkflow(t)
	theirs, _ := uploadedValue(t, w.Pool, w.project, other)
	otherProject := newID()
	require.NoError(t, w.q.CreateProject(t.Context(), &domain.Project{ID: otherProject, OrgID: "org-workflow-waits", Name: "other"}))
	foreign, _ := uploadedValue(t, w.Pool, otherProject, newID())

	cases := map[string]func(run string) domain.ValueRef{
		"WFL-006 a value another run uploaded": func(string) domain.ValueRef { return theirs },
		"WFL-056 a value of another project":   func(string) domain.ValueRef { return foreign },
		"WFL-006 a reference with another size": func(run string) domain.ValueRef {
			ref, _ := uploadedValue(t, w.Pool, w.project, run)
			ref.Size++
			return ref
		},
		"WFL-006 a reference with another hash": func(run string) domain.ValueRef {
			ref, _ := uploadedValue(t, w.Pool, w.project, run)
			ref.SHA256 = theirs.SHA256
			return ref
		},
		"WFL-006 a value that was never uploaded": func(string) domain.ValueRef {
			ref := theirs
			ref.Key = store.BigValueKey(w.project, newID())
			return ref
		},
		"WFL-006 a key outside the run's project": func(string) domain.ValueRef { ref := theirs; ref.Key = "values/elsewhere/" + newID(); return ref },
	}
	for name, refFor := range cases {
		t.Run(name, func(t *testing.T) {
			run := w.runningWorkflow(t)
			answer := w.open(t, run, 0, invokeWithInput(store.InvokeJob, w.jobSlug, refFor(run)))
			assert.Equal(t, store.WorkflowValueMissing, answer.Verdict)
			assert.Empty(t, w.waitRows(t, run), "no wait is written")
			var rows int
			require.NoError(t, w.Pool.QueryRow(t.Context(), `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, run).Scan(&rows))
			assert.Zero(t, rows, "no journal row is written")
			require.NoError(t, w.Pool.QueryRow(t.Context(),
				`SELECT count(*) FROM big_value_refs WHERE owner_kind = 'run' AND owner_id = $1`, run).Scan(&rows))
			assert.Zero(t, rows, "the run takes no value")
		})
	}
}

// WFL-006, WFL-090: a workflow invoked with an input over the inline limit gets the reference as its payload_ref
// and owns the value, so its first call carries input_ref.
func TestWFL006_WFL090_AnInvokedWorkflowGetsItsInputAsAReference(t *testing.T) {
	w := newWorkflowWaits(t)
	_, slug := w.currentWorkflow(t)
	run := w.runningWorkflow(t)
	ref, id := uploadedValue(t, w.Pool, w.project, run)

	answer := w.open(t, run, 0, invokeWithInput(store.InvokeWorkflow, slug, ref))
	require.Equal(t, store.WorkflowSaved, answer.Verdict)
	start := w.startInvokeChild(t, run)
	require.True(t, start.Started)

	payload, rawRef := payloadOf(t, w.Pool, start.ChildRunID)
	assert.Nil(t, payload)
	assert.Equal(t, ref, refOf(t, rawRef))
	assert.True(t, ownsValue(t, w.Pool, start.ChildRunID, id))
	callRun, err := w.q.GetWorkflowCallRun(store.PlatformContext(t.Context(), store.PlatformScheduler), start.ChildRunID)
	require.NoError(t, err)
	require.NotNil(t, callRun.PayloadRef, "the call of the child carries input_ref")
	assert.Equal(t, ref, *callRun.PayloadRef)

	again := w.startInvokeChild(t, run)
	assert.False(t, again.Started, "a repeated start takes nothing again")
}

// WFL-006: a trigger with an input the API stored before the transaction creates the run with the id the value was
// stored for, keeps only the reference, and makes the run its owner. The cleanup run that the end of the run creates
// gets the reference and owns the value too, so it can read it and a sweep keeps it after the parent is gone.
func TestWFL006_ATriggerWithAStoredInputTakesItAndItsCleanupRunToo(t *testing.T) {
	w := newWorkflowWaits(t)
	workflowID, _ := w.currentWorkflow(t)
	runID := newID()
	ref, id := uploadedValue(t, w.Pool, w.project, runID)

	run, fresh, err := w.q.TriggerWorkflow(t.Context(), scopedProject(w.project), &store.WorkflowTrigger{
		WorkflowID: workflowID, Payload: json.RawMessage(`{"big":true}`), PayloadRef: &ref, RunID: runID,
		TriggeredBy: domain.TriggerManual,
	}, nil)
	require.NoError(t, err)
	require.True(t, fresh)
	assert.Equal(t, runID, run.ID)
	require.NotNil(t, run.PayloadRef)
	payload, rawRef := payloadOf(t, w.Pool, runID)
	assert.Nil(t, payload, "the row keeps no inline copy")
	assert.Equal(t, ref, refOf(t, rawRef))
	assert.True(t, ownsValue(t, w.Pool, runID, id))
	read, err := w.q.GetWorkflowRun(t.Context(), scopedProject(w.project), runID)
	require.NoError(t, err)
	require.NotNil(t, read.PayloadRef)
	assert.Equal(t, ref, *read.PayloadRef)

	// The run registers a cleanup and ends: the cleanup run takes the input with it.
	claimed := lifecycleRun{id: runID, project: w.project}
	require.NoError(t, w.Pool.QueryRow(t.Context(), `
		UPDATE runs SET state = 'running', ready_generation = ready_generation + 1, started_at = now()
		WHERE id = $1 RETURNING ready_generation`, runID).Scan(&claimed.claim))
	_, err = w.Pool.Exec(t.Context(), `
		INSERT INTO run_attempts (run_id, project_id, attempt_number, claim_generation, lease_duration, heartbeat_at)
		VALUES ($1, $2, 1, $3, interval '1 hour', now())
		ON CONFLICT (run_id, attempt_number) DO UPDATE SET claim_generation = EXCLUDED.claim_generation`,
		runID, w.project, claimed.claim)
	require.NoError(t, err)
	answers, err := w.q.SaveWorkflowSteps(t.Context(), []store.WorkflowSave{{
		RunID: runID, ProjectID: w.project, Attempt: 1, Claim: claimed.claim, Met: -1, MaxSteps: 1000,
		Steps: []store.WorkflowStepWrite{{Key: uuid.New(), Name: "release", Type: string(domain.StepTypeDefer), State: "completed", Attempt: 1}},
	}})
	require.NoError(t, err)
	require.Equal(t, store.WorkflowSaved, answers[0].Verdict)
	_, err = w.q.EndWorkflowCall(t.Context(), scopedProject(w.project), store.WorkflowCallEnd{RunID: runID, Attempt: 1, Claim: claimed.claim},
		func(store.WorkflowCallState) store.WorkflowCallMove {
			return store.WorkflowCallMove{To: domain.RunStateCompleted}
		})
	require.NoError(t, err)

	var cleanup string
	require.NoError(t, w.Pool.QueryRow(t.Context(),
		`SELECT cleanup_run_id::text FROM workflow_cleanups WHERE parent_run_id = $1`, runID).Scan(&cleanup))
	_, rawRef = payloadOf(t, w.Pool, cleanup)
	assert.Equal(t, ref, refOf(t, rawRef))
	assert.True(t, ownsValue(t, w.Pool, cleanup, id), "the cleanup run owns the input of its parent")
	got, err := store.LookupBigValue(store.ProjectScopedContext(t.Context(), w.project), w.Pool,
		store.RunValueOwner(w.project, cleanup), ref.Key)
	require.NoError(t, err)
	assert.Equal(t, ref, got)

	_, err = w.Pool.Exec(t.Context(), `DELETE FROM big_value_refs WHERE owner_id = $1`, runID)
	require.NoError(t, err)
	sweepValues(t, w.Pool, w.project)
	assert.NotEqual(t, "deleting", valueRowState(t, w.Pool, id), "the sweep keeps the value of the cleanup run")
}

// WFL-006: a trigger whose idempotency key returns an earlier run creates no run, so its stored input has no owner
// and the sweep deletes it.
func TestWFL006_AStoredInputOfATriggerThatCreatesNoRunIsSwept(t *testing.T) {
	w := newWorkflowWaits(t)
	workflowID, _ := w.currentWorkflow(t)
	first, _, err := w.q.TriggerWorkflow(t.Context(), scopedProject(w.project), &store.WorkflowTrigger{
		WorkflowID: workflowID, IdempotencyKey: "same", TriggeredBy: domain.TriggerManual,
	}, nil)
	require.NoError(t, err)

	runID := newID()
	ref, id := uploadedValue(t, w.Pool, w.project, runID)
	again, fresh, err := w.q.TriggerWorkflow(t.Context(), scopedProject(w.project), &store.WorkflowTrigger{
		WorkflowID: workflowID, IdempotencyKey: "same", PayloadRef: &ref, RunID: runID, TriggeredBy: domain.TriggerManual,
	}, nil)
	require.NoError(t, err)
	assert.False(t, fresh)
	assert.Equal(t, first.ID, again.ID)
	var runs int
	require.NoError(t, w.Pool.QueryRow(t.Context(), `SELECT count(*) FROM runs WHERE id = $1`, runID).Scan(&runs))
	assert.Zero(t, runs)

	sweepValues(t, w.Pool, w.project)
	assert.Equal(t, "deleting", valueRowState(t, w.Pool, id), "a value without an owner goes")
}
