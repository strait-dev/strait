//go:build integration

package queue_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// TestPgQue_ClaimReadsEveryColumnIntoItsField holds the column order of the claim to the order of its scan. Two columns
// of one type that change places still scan, so each has a value of its own here.
func TestPgQue_ClaimReadsEveryColumnIntoItsField(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	st := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-claim-columns"))
	q := mustPgQueQueue(t)
	run := &domain.JobRun{
		ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Payload: json.RawMessage(`{"n": 1}`),
		TriggeredBy: domain.TriggerCron, CreatedBy: "cron", Priority: 7, ConcurrencyKey: "key-1",
		IdempotencyKey: "schedule:one", Tags: map[string]string{"team": "billing"},
		ScheduleID: newID(), ScheduleName: "nightly",
	}
	require.NoError(t, q.Enqueue(ctx, run))

	var claimed []domain.JobRun
	require.Eventually(t, func() bool {
		var err error
		claimed, err = q.DequeueN(ctx, 1)
		require.NoError(t, err)
		return len(claimed) == 1
	}, 10*time.Second, 20*time.Millisecond)

	got := claimed[0]
	assert.Equal(t, run.ID, got.ID)
	assert.Equal(t, job.ID, got.JobID)
	assert.Equal(t, job.ProjectID, got.ProjectID)
	assert.Equal(t, domain.RunStateRunning, got.Status)
	assert.Equal(t, 1, got.Attempt)
	assert.JSONEq(t, `{"n": 1}`, string(got.Payload))
	assert.Equal(t, domain.TriggerCron, got.TriggeredBy)
	assert.Equal(t, "cron", got.CreatedBy)
	assert.Equal(t, 7, got.Priority)
	assert.Equal(t, "key-1", got.ConcurrencyKey)
	assert.Equal(t, "schedule:one", got.IdempotencyKey)
	assert.Equal(t, run.Tags, got.Tags)
	assert.Equal(t, run.ScheduleID, got.ScheduleID)
	assert.Equal(t, "nightly", got.ScheduleName)
	assert.Equal(t, domain.RunKindJob, got.Kind)
	assert.Equal(t, int64(1), got.ClaimGeneration)
	assert.True(t, got.NoCostBudget)
	assert.NotNil(t, got.StartedAt)
	assert.Nil(t, got.NextRetryAt)

	// The store reads the same row with the same list.
	read, err := st.GetRun(ctx, run.ID)
	require.NoError(t, err)
	assert.Equal(t, run.ScheduleID, read.ScheduleID)
	assert.Equal(t, "nightly", read.ScheduleName)
}
