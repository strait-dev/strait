package events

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
	"strait/internal/testutil"
)

func TestRelayJobStats(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	project := testutil.ID("job-stats-project")
	job := testutil.ID("job-stats-job")
	created := time.Date(2026, 3, 4, 10, 0, 0, 0, time.UTC)

	event := func(t *testing.T, seq int, topic string, run runPayload) store.OutboxEvent {
		t.Helper()
		e := relayRunEvent(t, seq, project, run.RunID, topic, run.State)
		run.ProjectID = project
		payload, err := json.Marshal(run)
		require.NoError(t, err)
		e.Payload = payload
		return e
	}
	finishedRun := func(runID, state string) runPayload {
		started, ended := created.Add(time.Second), created.Add(3*time.Second)
		return runPayload{RunID: runID, JobID: job, State: state, CreatedAt: &created, StartedAt: &started, FinishedAt: &ended}
	}
	drain := func(t *testing.T, memory *relayMemory) {
		t.Helper()
		relay, _ := newTestRelay(t, memory)
		require.NoError(t, relay.Drain(ctx))
	}
	retry := func(t *testing.T, memory *relayMemory) {
		t.Helper()
		for id, outcome := range memory.outcomes {
			past := time.Now().Add(-time.Second)
			outcome.NextAttemptAt = &past
			memory.outcomes[id] = outcome
		}
		for i := range memory.owed {
			memory.owed[i].NextAttemptAt = time.Now().Add(-time.Second)
		}
		clear(memory.fail)
		drain(t, memory)
	}

	t.Run("INS-052 a finished run is counted with its outcome and duration", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		dead := finishedRun(testutil.ID("job-stats-dead"), "dead_letter")
		dead.FailureReason = "crash"
		neverStarted := runPayload{RunID: testutil.ID("job-stats-expired"), JobID: job, State: "expired"}
		memory.events = []store.OutboxEvent{
			event(t, 1, topicRunStateChanged, dead),
			event(t, 2, topicRunCreated, neverStarted),
		}

		drain(t, memory)

		two := 2 * time.Second
		testutil.AssertEqual(t, memory.samples, []store.JobRunSample{
			{
				ProjectID: project, JobID: job, CreatedAt: created,
				State: domain.RunStateDeadLetter, FailureReason: "crash", Duration: &two,
			},
			{ProjectID: project, JobID: job, CreatedAt: memory.events[1].CreatedAt, State: domain.RunStateExpired},
		})
	})

	t.Run("INS-052 a run that has not finished or is only deleted is not counted", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		noJob := finishedRun(testutil.ID("job-stats-no-job"), "completed")
		noJob.JobID = "not-a-job"
		memory.events = []store.OutboxEvent{
			event(t, 1, topicRunCreated, runPayload{RunID: testutil.ID("job-stats-queued"), JobID: job, State: "queued"}),
			event(t, 2, topicRunStateChanged, finishedRun(testutil.ID("job-stats-running"), "running")),
			event(t, 3, topicRunDeleted, finishedRun(testutil.ID("job-stats-deleted"), "completed")),
			event(t, 4, topicRunStateChanged, noJob),
		}

		drain(t, memory)

		assert.Empty(t, memory.samples)
		assert.Len(t, memory.published, 4)
	})

	for name, failing := range map[string]string{
		"INS-052 a failed fold leaves the run for a later pass, which counts it once": "job stats",
		"INS-052 a run is counted once when another sink of its event fails":          "notification",
		"INS-052 a run is counted once when the pass that folded it does not commit":  "mark",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			memory := newRelayMemory()
			memory.channels = []domain.NotificationChannel{relayChannel(project)}
			memory.events = []store.OutboxEvent{
				event(t, 1, topicRunStateChanged, finishedRun(testutil.ID("job-stats-retried"), "completed")),
			}
			memory.fail[failing] = errors.New("refused")
			relay, _ := newTestRelay(t, memory)
			_ = relay.Drain(ctx)
			require.Equal(t, failing == "notification", len(memory.samples) == 1, "only the sink that failed waits")
			require.Equal(t, failing == "mark", len(memory.published) == 0)

			retry(t, memory)

			assert.Len(t, memory.samples, 1)
			assert.Len(t, memory.published, 1)
		})
	}
}
