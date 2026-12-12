//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func TestUpsertDebouncePending(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-debounce-upsert"))

	d := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "key-1",
		Payload:     json.RawMessage(`{"hello":"world"}`),
		Priority:    5,
		TriggeredBy: "api",
		FireAt:      time.Now().UTC().Add(30 * time.Second),
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		d))
	require.NotEmpty(t, d.ID)
	require.False(t, d.CreatedAt.
		IsZero())
}

func TestUpsertDebouncePending_UpsertReplaces_RUNS042(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-debounce-replace"))
	fireAt := time.Date(2026, 6, 3, 12, 0, 0, 123456000, time.UTC)

	d1 := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "replace-key",
		Payload:     json.RawMessage(`{"v":1}`),
		Priority:    1,
		TriggeredBy: "api",
		FireAt:      fireAt,
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		d1))

	initialID := d1.ID
	initialCreatedAt := d1.CreatedAt

	same := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "replace-key",
		Payload:     json.RawMessage(`{"v":1}`),
		Priority:    1,
		TriggeredBy: "api",
		FireAt:      fireAt,
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		same))

	require.Equal(t, initialID,

		same.
			ID)
	require.True(t, same.CreatedAt.
		Equal(initialCreatedAt))

	d2 := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "replace-key",
		Payload:     json.RawMessage(`{"v":2}`),
		Priority:    10,
		TriggeredBy: "api",
		FireAt:      time.Now().UTC().Add(60 * time.Second),
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		d2))
	require.Equal(t, initialID,

		d2.ID,
	)

	// Should have only one row (replaced).
	var rowCount int
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT COUNT(*)::int
		FROM debounce_pending
		WHERE job_id = $1 AND debounce_key = $2`,

		job.ID, "replace-key",
	).Scan(&rowCount))
	require.Equal(t, 1, rowCount)

	var payload json.RawMessage
	var priority int
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT payload, priority
		FROM debounce_pending
		WHERE job_id = $1 AND debounce_key = $2`,

		job.ID, "replace-key",
	).Scan(&payload, &priority))
	require.True(t, jsonEqual(payload,
		json.RawMessage(`{"v":2}`),
	))
	require.Equal(t, 10, priority)
}

func TestListDueDebouncePending(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-debounce-list-due"))

	// Create a due debounce (fire_at in the past).
	due := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "due-key",
		Payload:     json.RawMessage(`{}`),
		TriggeredBy: "api",
		FireAt:      time.Now().UTC().Add(-1 * time.Minute),
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		due))

	// Create a future debounce.
	future := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "future-key",
		Payload:     json.RawMessage(`{}`),
		TriggeredBy: "api",
		FireAt:      time.Now().UTC().Add(10 * time.Minute),
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		future))

	items, err := q.ListDueDebouncePending(ctx, store.HeldDebounces{})
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, "due-key",

		items[0].DebounceKey,
	)
}

func TestListDueDebouncePending_FairAcrossProjects_RUNS048(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectA := testutil.ID("project-debounce-fair-a")
	projectB := testutil.ID("project-debounce-fair-b")
	jobA := mustCreateJob(t, ctx, q, projectA)
	jobB := mustCreateJob(t, ctx, q, projectB)
	fireAt := time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Microsecond)
	for i := range 101 {
		d := &domain.DebouncePending{
			JobID:       jobA.ID,
			ProjectID:   projectA,
			DebounceKey: "a-" + newID(),
			Payload:     json.RawMessage(`{}`),
			TriggeredBy: "api",
			FireAt:      fireAt.Add(time.Duration(i) * time.Microsecond),
		}
		require.NoError(t, q.UpsertDebouncePending(ctx,
			d))
	}
	projectBPending := &domain.DebouncePending{
		JobID:       jobB.ID,
		ProjectID:   projectB,
		DebounceKey: "b-1",
		Payload:     json.RawMessage(`{}`),
		TriggeredBy: "api",
		FireAt:      fireAt.Add(9 * time.Minute),
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		projectBPending,
	))

	items, err := q.ListDueDebouncePending(ctx, store.HeldDebounces{})
	require.NoError(t, err)

	require.Len(t, items, store.DueDebouncePage)
	require.Equal(t, projectA, items[0].ProjectID, "the oldest trigger comes first")
	require.Equal(t, projectBPending.ID, items[1].ID, "a project's newest trigger waits for one of each other project's")
}

func TestClaimDueDebouncePending_OnlyClaimsDueRows(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-debounce-claim"))
	due := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "claim-due",
		Payload:     json.RawMessage(`{"due":true}`),
		TriggeredBy: "api",
		FireAt:      time.Now().UTC().Add(-1 * time.Minute),
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		due))

	future := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "claim-future",
		Payload:     json.RawMessage(`{"future":true}`),
		TriggeredBy: "api",
		FireAt:      time.Now().UTC().Add(10 * time.Minute),
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		future))

	claimed, ok, err := q.ClaimDueDebouncePending(ctx, due.ID)
	require.NoError(t, err)
	require.False(t, !ok ||

		claimed ==
			nil || claimed.
		ID != due.ID ||
		claimed.
			DebounceKey !=
			"claim-due")

	stillDue, err := q.ListDueDebouncePending(ctx, store.HeldDebounces{})
	require.NoError(t, err)
	require.False(t, len(stillDue) !=
		1 || stillDue[0].ID != due.
		ID)

	claimed, ok, err = q.ClaimDueDebouncePending(ctx, future.ID)
	require.NoError(t, err)
	require.False(t, ok ||
		claimed !=
			nil)
}

func TestRescheduleDebouncePending_OnlyIfFireAtUnchanged(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-debounce-reschedule"))
	originalFireAt := time.Now().UTC().Add(-1 * time.Minute).Truncate(time.Microsecond)
	due := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "reschedule-key",
		Payload:     json.RawMessage(`{}`),
		TriggeredBy: "api",
		FireAt:      originalFireAt,
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		due))

	staleUpdated, err := q.RescheduleDebouncePending(ctx, due.ID, originalFireAt.Add(time.Second), time.Now().UTC().Add(5*time.Minute))
	require.NoError(t, err)
	require.False(t, staleUpdated)

	stillDue, err := q.ListDueDebouncePending(ctx, store.HeldDebounces{})
	require.NoError(t, err)
	require.False(t, len(stillDue) !=
		1 || stillDue[0].ID != due.
		ID)

	nextFireAt := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Microsecond)
	rescheduled, err := q.RescheduleDebouncePending(ctx, due.ID, originalFireAt, nextFireAt)
	require.NoError(t, err)
	require.True(t, rescheduled)

	claimed, ok, err := q.ClaimDueDebouncePending(ctx, due.ID)
	require.NoError(t, err)
	require.False(t, ok ||
		claimed !=
			nil)
}

func TestCompleteDebouncePending_DeletesOnlyUnchangedClaim(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-debounce-complete"))
	originalFireAt := time.Now().UTC().Add(-1 * time.Minute).Truncate(time.Microsecond)
	due := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "complete-key",
		Payload:     json.RawMessage(`{"v":1}`),
		TriggeredBy: "api",
		FireAt:      originalFireAt,
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		due))

	updated := *due
	updated.FireAt = time.Now().UTC().Add(10 * time.Minute).Truncate(time.Microsecond)
	updated.Payload = json.RawMessage(`{"v":2}`)
	require.NoError(t, q.UpsertDebouncePending(ctx,
		&updated))

	completed, err := q.CompleteDebouncePending(ctx, due.ID, originalFireAt)
	require.NoError(t, err)
	require.False(t, completed)

	completed, err = q.CompleteDebouncePending(ctx, due.ID, updated.FireAt)
	require.NoError(t, err)
	require.True(t, completed)
}

func TestInsertDebouncePendingIfAbsent_PreservesNewerPending(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-debounce-restore"))
	newer := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "restore-key",
		Payload:     json.RawMessage(`{"v":2}`),
		TriggeredBy: "api",
		FireAt:      time.Now().UTC().Add(10 * time.Minute),
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		newer))

	oldClaim := &domain.DebouncePending{
		ID:          testutil.ID("old-claim"),
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "restore-key",
		Payload:     json.RawMessage(`{"v":1}`),
		TriggeredBy: "api",
		FireAt:      time.Now().UTC().Add(-1 * time.Minute),
	}
	inserted, err := q.InsertDebouncePendingIfAbsent(ctx, oldClaim)
	require.NoError(t, err)
	require.False(t, inserted)

	items, err := q.ListDueDebouncePending(ctx, store.HeldDebounces{})
	require.NoError(t, err)
	require.Empty(t, items)
}

func TestDeleteDebouncePending(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-debounce-delete"))

	d := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "delete-key",
		Payload:     json.RawMessage(`{}`),
		TriggeredBy: "api",
		FireAt:      time.Now().UTC().Add(-1 * time.Minute),
	}
	require.NoError(t, q.UpsertDebouncePending(ctx,
		d))
	require.NoError(t, q.DeleteDebouncePending(ctx,
		d.ID))

	// Verify it was deleted by listing due items.
	items, err := q.ListDueDebouncePending(ctx, store.HeldDebounces{})
	require.NoError(t, err)

	for _, item := range items {
		require.NotEqual(t, d.ID,

			item.ID,
		)
	}
}

// A trigger that arrives while a poller is firing the slot waits for that
// transaction and then starts a new pending row. It is never dropped.
func TestUpsertDebouncePending_DuringFireStartsNewPending(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateJob(t, ctx, q, testutil.ID("project-debounce-during-fire"))
	first := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "firing",
		Payload:     json.RawMessage(`{"v":1}`),
		TriggeredBy: "api",
		FireAt:      time.Now().UTC().Add(-time.Minute),
	}
	require.NoError(t, q.UpsertDebouncePending(ctx, first))

	second := &domain.DebouncePending{
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		DebounceKey: "firing",
		Payload:     json.RawMessage(`{"v":2}`),
		TriggeredBy: "api",
		FireAt:      time.Now().UTC().Add(time.Minute),
	}
	upserted := make(chan error, 1)
	var wg conc.WaitGroup
	defer wg.Wait()

	require.NoError(t, q.WithTx(ctx, func(txCtx context.Context, tx store.DBTX) error {
		claimed, ok, err := q.ClaimDueDebouncePendingInTx(txCtx, tx, first.ID)
		require.NoError(t, err)
		require.True(t, ok)

		wg.Go(func() { upserted <- q.UpsertDebouncePending(ctx, second) })
		select {
		case err := <-upserted:
			require.Failf(t, "the upsert did not wait for the firing transaction", "error: %v", err)
		case <-time.After(300 * time.Millisecond):
		}

		completed, err := q.CompleteDebouncePendingInTx(txCtx, tx, claimed.ID, claimed.FireAt)
		require.NoError(t, err)
		require.True(t, completed)
		return nil
	}))
	require.NoError(t, <-upserted)
	require.NotEqual(t, first.ID, second.ID, "the new trigger has its own pending row")

	var payload string
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT payload::text FROM debounce_pending WHERE job_id = $1 AND debounce_key = $2`,
		job.ID, "firing").Scan(&payload))
	require.JSONEq(t, `{"v":2}`, payload)
}
