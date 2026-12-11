//go:build integration

package queue_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOutbox_WriteInTxHappyPath(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-outbox-happy"))

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = tx.Rollback(ctx) }()

	entries := []queue.OutboxEntry{{
		ProjectID: job.ProjectID,
		JobID:     job.ID,
		Payload:   json.RawMessage(`{"key":"value"}`),
		Metadata:  map[string]any{"source": "test"},
		Priority:  5,
	}}
	require.NoError(t, queue.
		WriteOutboxInTx(ctx,
			tx, entries))
	require.NoError(t, tx.Commit(ctx))

	// Verify the row is present and unconsumed.
	count, err := st.CountUnconsumedOutbox(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
}

func TestOutbox_RollbackLeavesNothing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-outbox-rollback"))

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	require.NoError(t, queue.
		WriteOutboxInTx(ctx,
			tx, []queue.OutboxEntry{{ProjectID: job.ProjectID, JobID: job.
				ID}}))
	require.NoError(t, tx.Rollback(ctx))

	count, _ := st.CountUnconsumedOutbox(ctx)
	assert.Equal(t, 0, count)
}

func TestOutbox_IdempotentOnIDConflict(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-outbox-idem"))

	fixedID := newID()
	for range 3 {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		require.NoError(t, queue.
			WriteOutboxInTx(ctx,
				tx, []queue.OutboxEntry{{
					ID: fixedID,

					ProjectID: job.ProjectID,
					JobID:     job.ID,
				}}))
		require.NoError(t, tx.Commit(ctx))
	}
	count, _ := st.CountUnconsumedOutbox(ctx)
	assert.Equal(t, 1, count)
}

func TestOutbox_ClaimMarkCycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-outbox-claim"))

	// Write 3 entries.
	tx, _ := testDB.Pool.Begin(ctx)
	_ = queue.WriteOutboxInTx(ctx, tx, []queue.OutboxEntry{
		{ProjectID: job.ProjectID, JobID: job.ID},
		{ProjectID: job.ProjectID, JobID: job.ID},
		{ProjectID: job.ProjectID, JobID: job.ID},
	})
	_ = tx.Commit(ctx)

	// Flusher-style claim + mark in the same transaction.
	flushTx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)

	rows, err := store.ClaimOutboxInTx(ctx, flushTx, 10, "test-flusher", time.Minute)
	require.NoError(t, err)
	assert.Len(t, rows, 3)

	ids := make([]string, 0, len(rows))
	for _, r := range rows {
		ids = append(ids, r.ID)
	}
	require.NoError(t, store.MarkOutboxConsumedInTx(ctx, flushTx, ids))

	require.NoError(t, flushTx.Commit(ctx))

	// All consumed now.
	count, _ := st.CountUnconsumedOutbox(ctx)
	assert.Equal(t, 0, count)
}

func TestOutbox_OldestAge(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-outbox-age"))

	tx, _ := testDB.Pool.Begin(ctx)
	_ = queue.WriteOutboxInTx(ctx, tx, []queue.OutboxEntry{{
		ProjectID: job.ProjectID, JobID: job.ID,
	}})
	_ = tx.Commit(ctx)

	time.Sleep(100 * time.Millisecond)
	age, err := st.OldestUnconsumedOutboxAge(ctx)
	require.NoError(t, err)
	assert.GreaterOrEqual(t,

		age, 50*
			time.Millisecond,
	)
}

func TestOutbox_ValidationErrors(t *testing.T) {
	ctx := context.Background()
	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)

	defer func() { _ = tx.Rollback(ctx) }()

	cases := []queue.OutboxEntry{
		{JobID: testutil.ID("j1")},     // missing project
		{ProjectID: testutil.ID("p1")}, // missing job
	}
	for _, e := range cases {
		assert.Error(t, queue.WriteOutboxInTx(ctx, tx,
			[]queue.OutboxEntry{e}))
	}
}

func TestOutbox_EmptyWriteNoOp(t *testing.T) {
	ctx := context.Background()
	tx, _ := testDB.Pool.Begin(ctx)
	defer func() { _ = tx.Rollback(ctx) }()
	assert.NoError(t, queue.
		WriteOutboxInTx(ctx,
			tx, nil))
	assert.NoError(t, queue.
		WriteOutboxInTx(ctx,
			tx, []queue.OutboxEntry{}))
}

func TestOutbox_ConcurrentFlushersDoNotDuplicate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-outbox-concurrent"))

	// Write 20 entries.
	tx, _ := testDB.Pool.Begin(ctx)
	entries := make([]queue.OutboxEntry, 0, 20)
	for range 20 {
		entries = append(entries, queue.OutboxEntry{
			ProjectID: job.ProjectID, JobID: job.ID,
		})
	}
	_ = queue.WriteOutboxInTx(ctx, tx, entries)
	_ = tx.Commit(ctx)
	_ = st

	// The first flusher owns the outbox until it commits, so a second flusher
	// claims nothing in the meantime and nothing twice afterwards.
	first, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer first.Rollback(ctx) //nolint:errcheck // no-op after commit.
	claimed, err := store.ClaimOutboxInTx(ctx, first, 5, "first", time.Minute)
	require.NoError(t, err)
	require.Len(t, claimed, 5)

	second, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	defer second.Rollback(ctx) //nolint:errcheck // no-op after commit.
	blocked, err := store.ClaimOutboxInTx(ctx, second, 20, "second", time.Minute)
	require.NoError(t, err)
	require.Empty(t, blocked)

	ids := make([]string, 0, len(claimed))
	for _, r := range claimed {
		ids = append(ids, r.ID)
	}
	require.NoError(t, store.MarkOutboxConsumedInTx(ctx, first, ids))
	require.NoError(t, store.MarkOutboxClaimsAckedInTx(ctx, first, ids))
	require.NoError(t, first.Commit(ctx))

	rest, err := store.ClaimOutboxInTx(ctx, second, 20, "second", time.Minute)
	require.NoError(t, err)
	require.Len(t, rest, 15)
	for _, r := range rest {
		assert.NotContains(t, ids, r.ID)
	}
}
