//go:build integration

package approvals_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/store"
)

// onRuns makes the service work on runs.
func (w *world) onRuns(t *testing.T, runs testRuns) {
	t.Helper()
	var err error
	w.runs = runs
	w.s, err = newService(w.q, runs)
	require.NoError(t, err)
}

// inbox is what waits for the person's answer.
func (w *world) inbox(t *testing.T, person string, limit int, before string) ([]approvals.Approval, error) {
	t.Helper()
	views, err := w.s.List(t.Context(), w.scope, w.user(person), approvals.Filter{Waiting: true, Limit: limit, Before: before})
	waiting := make([]approvals.Approval, 0, len(views))
	for i := range views {
		assert.True(t, views[i].CanReject)
		waiting = append(waiting, views[i].Approval)
	}
	return waiting, err
}

func reject(a *approvals.Approval) approvals.Answer {
	return approvals.Answer{ApprovalID: a.ID, Verdict: approvals.VerdictReject, ReasonCode: approvals.ReasonTooRisky}
}

// endRun ends the run the way its owner does: the row first, then its approvals.
func (w *world) endRun(ctx context.Context, runID string) error {
	return w.runs.InTx(store.ProjectScopedContext(ctx, w.project), func(ctx context.Context, tx approvals.Tx) error {
		open, err := tx.LockRuns(ctx, []approvals.Run{{ProjectID: w.project, RunID: runID}})
		if err != nil || len(open) == 0 {
			return err
		}
		owned, _ := store.TxFromContext(ctx)
		if _, err := owned.Exec(ctx, `UPDATE approval_test_runs SET ended = true WHERE id = $1`, runID); err != nil {
			return err
		}
		entries, err := w.s.CancelRuns(ctx, tx.Queries(), w.scope, []string{runID})
		return appended(ctx, tx, err, entries...)
	})
}

func (w *world) environment(t *testing.T) string {
	t.Helper()
	id := newID()
	execSQL(t, `INSERT INTO environments (id, project_id, name, slug) VALUES ($1::uuid, $2, $1::uuid::text, $1::uuid::text)`, id, w.project)
	return id
}

// announced are the topics of the approval's events, in order.
func announced(t *testing.T, a *approvals.Approval) []string {
	t.Helper()
	return list(t, `SELECT topic FROM event_outbox WHERE aggregate_id = $1 ORDER BY id`, a.ID)
}
