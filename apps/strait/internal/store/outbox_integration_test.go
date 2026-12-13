//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// writeConsumedOutboxRow inserts a consumed enqueue outbox row. Nothing in the
// server writes the table, so its guards are tested with rows of their own. An
// empty errText is a row that became a run.
func writeConsumedOutboxRow(t *testing.T, ctx context.Context, projectID, jobID, id string, consumedAt time.Time, errText string) {
	t.Helper()
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO enqueue_outbox (id, project_id, environment_id, job_id, payload, consumed_at, error)
		VALUES ($1, $2, (SELECT j.environment_id FROM jobs j WHERE j.id = $3), $3, '{"ok":true}', $4, NULLIF($5, ''))`,
		id, projectID, jobID, consumedAt.UTC(), errText)
	require.NoError(t, err)
}

func outboxRowExists(t *testing.T, ctx context.Context, id string) bool {
	t.Helper()
	var exists bool
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM enqueue_outbox WHERE id = $1)`, id).Scan(&exists))
	return exists
}

func TestArchiveConsumedOutboxBatch_PreservesQuarantinedRows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	mustClean(t, ctx)

	q := mustStore(t)
	job := baseJob(newID(), testutil.ID("project-outbox-archive"))
	require.NoError(t, q.CreateJob(ctx, job))

	past := time.Now().Add(-10 * time.Minute)
	quarantined, consumed := testutil.ID("quarantined-1"), testutil.ID("consumed-1")
	writeConsumedOutboxRow(t, ctx, job.ProjectID, job.ID, quarantined, past, "some error")
	writeConsumedOutboxRow(t, ctx, job.ProjectID, job.ID, consumed, past, "")

	archived, err := q.ArchiveConsumedOutboxBatch(ctx, time.Minute, 100)
	require.NoError(t, err)
	assert.EqualValues(t, 1, archived)
	assert.True(t, outboxRowExists(t, ctx, quarantined))
	assert.False(t, outboxRowExists(t, ctx, consumed))
}

// The relay reads this for every batch that holds a run event, so a failure here
// stops every webhook, notification and export.
func TestListOutboxRunDetails(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-outbox-detail"))
	run := baseRun(job, newID())
	require.NoError(t, q.CreateRun(ctx, run))

	details, err := q.ListOutboxRunDetails(ctx, store.NewSystemScope("outbox-relay"), []string{run.ID}, nil, false)

	require.NoError(t, err)
	require.Contains(t, details, run.ID)
	require.NotEmpty(t, run.JobVersionID)
	require.Equal(t, run.JobVersionID, details[run.ID].JobVersionID)
}
