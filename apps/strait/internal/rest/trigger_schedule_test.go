package rest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
)

func TestTriggerExpiresAtPriority_RUNS057(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 4, 12, 0, 0, 0, time.UTC)
	scheduledAt := now.Add(time.Hour)
	ttlSecs := 30
	srv := &Server{config: &config.Config{DefaultRunTTLSecs: 90}}
	job := &domain.Job{TimeoutSecs: 10, RunTTLSecs: 60}

	got := srv.triggerExpiresAt(job, TriggerRequest{TTLSecs: &ttlSecs}, &scheduledAt, now)
	want := scheduledAt.Add(30 * time.Second)
	require.True(
		t, got.Equal(want))

	got = srv.triggerExpiresAt(job, TriggerRequest{}, &scheduledAt, now)
	want = scheduledAt.Add(60 * time.Second)
	require.True(
		t, got.Equal(want))

	job.RunTTLSecs = 0
	got = srv.triggerExpiresAt(job, TriggerRequest{}, &scheduledAt, now)
	want = scheduledAt.Add(90 * time.Second)
	require.True(
		t, got.Equal(want))

	srv.config.DefaultRunTTLSecs = 0
	got = srv.triggerExpiresAt(job, TriggerRequest{}, &scheduledAt, now)
	want = scheduledAt.Add(70 * time.Second)
	require.True(
		t, got.Equal(want))
}
