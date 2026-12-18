package scheduler

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// passRecordingStore notes the first read of each reaper pass.
type passRecordingStore struct {
	*mockReaperStore

	passes []string
}

func (s *passRecordingStore) ListStaleRuns(context.Context, time.Duration) ([]domain.JobRun, error) {
	s.note("stale runs")
	return nil, nil
}

func (s *passRecordingStore) ListExpiredRuns(context.Context) ([]domain.JobRun, error) {
	s.note("expired runs")
	return nil, nil
}

func (s *passRecordingStore) ResetStuckWebhookDeliveries(context.Context) (int64, error) {
	s.note("stuck deliveries")
	return 0, nil
}

func (s *passRecordingStore) ClaimAPIKeysDueRotation(context.Context, store.SystemScope, int64, int) ([]domain.APIKey, error) {
	s.note("key rotation")
	return nil, nil
}

func (s *passRecordingStore) ListReceivedEventTriggersWithStaleSteps(context.Context) ([]domain.EventTrigger, error) {
	s.note("received events")
	return nil, nil
}

func (s *passRecordingStore) ListStalledPipelineRuns(context.Context, time.Duration) ([]domain.PipelineRun, error) {
	s.note("stalled pipelines")
	return nil, nil
}

func (s *passRecordingStore) ListOrphanedStepRuns(context.Context) ([]store.OrphanedStepRun, error) {
	s.note("orphaned steps")
	return nil, nil
}

func (s *passRecordingStore) ListDLQDepthByJob(context.Context) ([]store.DLQJobDepth, error) {
	s.note("dead letter depth")
	return nil, nil
}

func (s *passRecordingStore) ListQueueDepthByJob(context.Context) ([]store.QueueJobDepth, error) {
	s.note("queue depth")
	return nil, nil
}

func (s *passRecordingStore) PurgeDeadAPIKeys(context.Context, time.Time, int) (int64, error) {
	s.note("dead keys")
	return 0, nil
}

func (s *passRecordingStore) SweepIdleCircuits(context.Context, store.SystemScope, int) (int64, error) {
	s.note("idle circuits")
	return 0, nil
}

func (s *passRecordingStore) ListAuditEventsDeadletterWithAttempts(context.Context, int) ([]domain.AuditEvent, []string, []store.AuditDeadletterAttemptInfo, error) {
	s.note("audit dead letter")
	return nil, nil, nil, nil
}

func (s *passRecordingStore) note(pass string) { s.passes = append(s.passes, pass) }

func TestReaperJobs(t *testing.T) {
	t.Parallel()

	recovery := []string{"stale runs", "expired runs", "stuck deliveries"}
	repair := []string{"received events", "stalled pipelines", "orphaned steps"}
	housekeeping := []string{"dead letter depth", "queue depth", "dead keys", "idle circuits", "audit dead letter"}
	rotation := []string{"key rotation"}
	newReaper := func() (*Reaper, *passRecordingStore) {
		st := &passRecordingStore{mockReaperStore: &mockReaperStore{}}
		return NewReaper(st, time.Minute, 0, 0, 0, false, nil), st
	}

	t.Run("DUR-375 each reaper job makes its own passes under its own lock", func(t *testing.T) {
		t.Parallel()
		want := []struct {
			name   string
			lock   int64
			passes []string
		}{
			{name: "reaper", lock: reaperAdvisoryLockID, passes: recovery},
			{name: "pipeline_repair", lock: pipelineRepairLockID, passes: repair},
			{name: "reaper_housekeeping", lock: reaperHousekeepingLockID, passes: housekeeping},
			{name: "api_key_rotation", lock: apiKeyRotationLockID, passes: rotation},
		}
		r, st := newReaper()
		jobs := r.Jobs()
		require.Len(t, jobs, len(want))

		for i, job := range jobs {
			st.passes = nil
			require.NoError(t, job.RunOnce(context.Background()))

			assert.Equal(t, want[i].name, job.Name)
			assert.Equal(t, want[i].lock, job.LockID, job.Name)
			assert.Equal(t, want[i].passes, st.passes, job.Name)
		}
	})

	t.Run("DUR-375 one full cycle makes every pass once", func(t *testing.T) {
		t.Parallel()
		r, st := newReaper()

		r.ReapOnce(context.Background())

		assert.Equal(t, slices.Concat(recovery, repair, housekeeping, rotation), st.passes)
	})
}
