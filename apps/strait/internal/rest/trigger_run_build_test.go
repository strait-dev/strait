package rest

import (
	"context"
	"encoding/json"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
)

func TestNewTriggerRun_BuildsDelayedRun(t *testing.T) {
	t.Parallel()

	ttlSecs := 120
	now := time.Date(2026, 6, 3, 12, 0, 0, 0, time.UTC)
	scheduledAt := now.Add(10 * time.Minute)
	ctx := context.WithValue(context.Background(), ctxActorIDKey, "user-bulk")
	job := &domain.Job{
		ID:                 "job-bulk",
		ProjectID:          "project-1",
		Tags:               map[string]string{"team": "platform", "tier": "base"},
		DefaultRunMetadata: map[string]string{"source": "job-default"},
		TimeoutSecs:        30,
		RunTTLSecs:         600,
		Version:            3,
		VersionID:          "version-3",
		ExecutionMode:      domain.ExecutionModeWorker,
		Queue:              "priority",
	}
	item := BulkTriggerItem{
		Tags:           map[string]string{"tier": "override", "region": "eu"},
		ScheduledAt:    &scheduledAt,
		Priority:       7,
		IdempotencyKey: "idem-1",
		TTLSecs:        &ttlSecs,
		ConcurrencyKey: "customer-1",
	}

	run, err := (&Server{config: &config.Config{}}).newTriggerRun(newTriggerRunBase(ctx, &TriggerJobInput{}, bulkTriggerJobRoute, now), &triggerRequestState{
		job:            job,
		req:            item.triggerRequest(),
		payload:        json.RawMessage(`{"n":1}`),
		idempotencyKey: item.IdempotencyKey,
	})
	require.NoError(t, err)
	require.NotEmpty(t, run.ID)
	require.False(t, run.JobID !=
		job.ID ||
		run.ProjectID !=
			job.
				ProjectID)
	require.True(
		t, maps.Equal(run.
			Tags, map[string]string{
			"team": "platform", "tier": "override",

			"region": "eu",
		}))
	require.Equal(t, domain.RunStateScheduled,

		run.Status,
	)
	require.Equal(t, 1, run.Attempt)
	require.Equal(t, `{"n":1}`, string(run.
		Payload))
	require.Equal(t, domain.TriggerManual,

		run.TriggeredBy,
	)
	require.False(t, run.ScheduledAt ==
		nil ||
		!run.ScheduledAt.
			Equal(scheduledAt))
	require.Equal(t, item.Priority,
		run.Priority,
	)
	require.Equal(t, item.IdempotencyKey,

		run.IdempotencyKey,
	)
	require.False(t, run.JobVersion !=
		job.
			Version ||
		run.JobVersionID !=
			job.VersionID)
	require.Equal(t, "user-bulk",
		run.CreatedBy,
	)
	require.False(t, run.ExpiresAt ==
		nil ||
		!run.ExpiresAt.
			Equal(scheduledAt.Add(120*time.Second)),
	)
	require.False(t, run.ExecutionMode !=
		domain.ExecutionModeWorker ||
		run.QueueName !=
			"priority",
	)
	require.Equal(t, item.ConcurrencyKey,

		run.ConcurrencyKey,
	)
	require.Equal(t, "job-default", run.Metadata["source"])
	require.Equal(t, bulkTriggerJobRoute, run.Metadata[domain.RunMetadataSentryRoute])
}

func TestNewTriggerRun_BuildsQueuedRun(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 3, 12, 0, 0, 0, time.UTC)
	run, err := (&Server{config: &config.Config{}}).newTriggerRun(newTriggerRunBase(context.Background(), &TriggerJobInput{}, bulkTriggerJobRoute, now), &triggerRequestState{
		job: &domain.Job{
			ID:          "job-bulk",
			ProjectID:   "project-1",
			TimeoutSecs: 30,
		},
		payload: json.RawMessage(`{}`),
	})
	require.NoError(t, err)
	require.Equal(t, domain.RunStateQueued,

		run.Status)
	require.Nil(t, run.ScheduledAt)
}
