//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tracelog/wftrace"
)

// told is what the database holds about a run in the outbox and in the Record under cleanup.failed.
type told struct{ events, records int }

func toldOf(t *testing.T, ctx context.Context, runID string) told {
	t.Helper()
	var got told
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM event_outbox WHERE topic = 'cleanup.failed' AND aggregate_id = $1::text),
		       (SELECT count(*) FROM record_entries WHERE action = 'cleanup.failed' AND run_id = $1::text::uuid)`, runID).
		Scan(&got.events, &got.records))
	return got
}

// claimedCleanup returns the claimed cleanup run of a completed run with one cleanup, its parent, and the recording
// of both, which holds what was told.
func claimedCleanup(t *testing.T, ctx context.Context, q *store.Queries) (cleanup, parent lifecycleRun, rec *wfTrace) {
	t.Helper()
	parent = mustLifecycleRun(t, ctx, newID(), "")
	mustClaimLifecycleRun(t, ctx, &parent)
	rec = newWFTrace(t, workflowCleanupModel, wftrace.Run("running"), wftrace.Set("open", true),
		wftrace.Set("reg", []any{}), wftrace.Set("clean", "none"), wftrace.Set("events", 0), wftrace.Set("records", 0))
	registerCleanups(t, ctx, q, parent, rec, 1)
	endLifecycleCall(t, ctx, q, parent, store.WorkflowCallMove{To: domain.RunStateCompleted})
	rec.do("Complete", nil, wftrace.Run("completed"), wftrace.Set("open", false), wftrace.Set("clean", "scheduled"))
	made, ok := readCleanupOf(t, ctx, parent.id)
	require.True(t, ok)
	cleanup = lifecycleRun{id: made.id, project: parent.project}
	releaseCleanupRun(t, ctx, &cleanup, rec)
	return cleanup, parent, rec
}

// WFL-149: the end of a cleanup run that left a cleanup undone writes cleanup.failed to the outbox and to the Record
// in its own transaction, once, and no other end does.
func TestConform_WFL149_TheEndOfACleanupRunTellsWhatItLeftUndone(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	for _, tc := range []struct {
		name, action string
		move         store.WorkflowCallMove
		want         told
	}{
		{"failed", "Finish", store.WorkflowCallMove{
			To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable, Error: "secret-of-the-customer",
		}, told{1, 1}},
		{"dead_letter", "GiveUp", store.WorkflowCallMove{
			To: domain.RunStateDeadLetter, Reason: domain.FailureReasonUnreachable, Error: "secret-of-the-customer",
		}, told{1, 1}},
		{"completed", "Finish", store.WorkflowCallMove{To: domain.RunStateCompleted}, told{}},
	} {
		t.Run("WFL-149 "+tc.name, func(t *testing.T) {
			cleanup, parent, rec := claimedCleanup(t, ctx, q)
			endLifecycleCall(t, ctx, q, cleanup, tc.move)
			got := toldOf(t, ctx, cleanup.id)
			assert.Equal(t, tc.want, got)
			rec.do(tc.action, nil, wftrace.Set("clean", string(lifecycleState(t, ctx, cleanup.id))),
				wftrace.Set("events", got.events), wftrace.Set("records", got.records))
			rec.conform()
			assert.Equal(t, told{}, toldOf(t, ctx, parent.id), "nothing is told about the parent")
			assert.Equal(t, domain.RunStateCompleted, lifecycleState(t, ctx, parent.id))

			endLifecycleCall(t, ctx, q, cleanup, tc.move)
			assert.Equal(t, tc.want, toldOf(t, ctx, cleanup.id), "a repeat of the end tells nothing more")
			if tc.want.events == 0 {
				return
			}
			var event, entry []byte
			var eventProject, entryProject, actor string
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				SELECT payload, project_id::text FROM event_outbox
				WHERE topic = 'cleanup.failed' AND aggregate_id = $1::text`, cleanup.id).Scan(&event, &eventProject))
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				SELECT data, project_id::text, actor_type FROM record_entries
				WHERE action = 'cleanup.failed' AND run_id = $1::uuid`, cleanup.id).Scan(&entry, &entryProject, &actor))
			assert.Equal(t, []string{parent.project, parent.project, "system"}, []string{eventProject, entryProject, actor})
			assert.JSONEq(t, string(event), string(entry))
			assert.NotContains(t, string(event), "secret-of-the-customer", "the error stays on the run")
			var body map[string]any
			require.NoError(t, json.Unmarshal(event, &body))
			assert.Equal(t, cleanup.id, body["run_id"])
			assert.Equal(t, parent.id, body["parent_run_id"])
			assert.Equal(t, string(tc.move.To), body["state"])
			assert.Equal(t, string(tc.move.Reason), body["failure_reason"])
		})
	}

	t.Run("WFL-149 a person who cancels the cleanup run is told nothing", func(t *testing.T) {
		cleanup, _, rec := claimedCleanup(t, ctx, q)
		_, err := q.CancelWorkflowRun(ctx, cleanup.scope(t), cleanup.id, "not needed", time.Now())
		require.NoError(t, err)
		got := toldOf(t, ctx, cleanup.id)
		assert.Equal(t, told{}, got)
		rec.do("CancelClean", nil, wftrace.Set("clean", string(lifecycleState(t, ctx, cleanup.id))),
			wftrace.Set("events", got.events), wftrace.Set("records", got.records))
		rec.conform()
	})

	t.Run("WFL-149 a run that is no cleanup run tells nothing when it throws strait.cleanup_failed", func(t *testing.T) {
		run := mustLifecycleRun(t, ctx, newID(), "")
		mustClaimLifecycleRun(t, ctx, &run)
		endLifecycleCall(t, ctx, q, run, store.WorkflowCallMove{
			To: domain.RunStateDeadLetter, Reason: domain.FailureReasonJobError, Error: "thrown",
			Declared: &domain.DeclaredError{Type: "strait.cleanup_failed", Message: "thrown"},
		})
		assert.Equal(t, domain.RunStateDeadLetter, lifecycleState(t, ctx, run.id))
		assert.Equal(t, told{}, toldOf(t, ctx, run.id))
	})
}

// WFL-149: the end, the event and the Record entry are one transaction. When the last of them fails none is there,
// and the next try of the same end writes all three.
func TestCleanupFailed_WFL149_AFailedAppendUndoesTheEnd(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	cleanup, _, _ := claimedCleanup(t, ctx, q)
	move := store.WorkflowCallMove{To: domain.RunStateFailed, Reason: domain.FailureReasonNonRetryable, Error: "x"}

	broken := mustStore(t)
	errAppend := errors.New("the append failed")
	store.SetAuditEventPostInsertHookForTest(broken, func(context.Context) error { return errAppend })
	_, err := broken.EndWorkflowCall(ctx, cleanup.scope(t),
		store.WorkflowCallEnd{RunID: cleanup.id, Attempt: 1, Claim: cleanup.claim},
		func(state store.WorkflowCallState) store.WorkflowCallMove {
			assert.True(t, state.Cleanup, "the decision knows that the run is a cleanup run")
			return move
		})
	require.ErrorIs(t, err, errAppend)
	assert.Equal(t, domain.RunStateRunning, lifecycleState(t, ctx, cleanup.id), "the run did not end")
	assert.Equal(t, told{}, toldOf(t, ctx, cleanup.id))

	endLifecycleCall(t, ctx, q, cleanup, move)
	assert.Equal(t, domain.RunStateFailed, lifecycleState(t, ctx, cleanup.id))
	assert.Equal(t, told{1, 1}, toldOf(t, ctx, cleanup.id))
}
