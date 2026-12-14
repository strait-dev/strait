//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// batchWait is a pipeline step that waits for an event, with the trigger that holds the wait.
type batchWait struct {
	wait    store.EventStepWait
	wfRunID string
}

func mustCreateBatchWait(t *testing.T, ctx context.Context, q *store.Queries, projectID string) batchWait {
	t.Helper()
	_, wfRun, stepRun := mustCreatePipelineStepFixture(t, ctx, q, projectID, domain.StepWaiting)
	trigger := mustCreatePipelineStepEventTrigger(t, ctx, q, projectID, wfRun.ID, stepRun.ID,
		domain.EventTriggerStatusWaiting, "evt-"+newID(), time.Now().UTC(), nil)
	return batchWait{wait: store.EventStepWait{TriggerID: trigger.ID, StepRunID: stepRun.ID}, wfRunID: wfRun.ID}
}

type waitRows struct {
	Trigger, Sender, Step string
	Response, Output      string
	Received, Finished    bool
}

func readWaitRows(t *testing.T, ctx context.Context, w batchWait) waitRows {
	t.Helper()
	var got waitRows
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT e.status, e.sent_by, s.status, COALESCE(e.response_payload::text, ''), COALESCE(s.output::text, ''),
		       e.received_at IS NOT NULL, s.finished_at IS NOT NULL
		FROM event_triggers e JOIN pipeline_step_runs s ON s.id = e.pipeline_step_run_id
		WHERE e.id = $1`, w.wait.TriggerID).Scan(
		&got.Trigger, &got.Sender, &got.Step, &got.Response, &got.Output, &got.Received, &got.Finished))
	return got
}

func waits(batch ...batchWait) []store.EventStepWait {
	out := make([]store.EventStepWait, len(batch))
	for i := range batch {
		out[i] = batch[i].wait
	}
	return out
}

func TestReceiveEventsAndCompleteSteps(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	owner := scopedProject(newID())
	other := scopedProject(newID())
	payload := json.RawMessage(`{"go":true}`)
	now := time.Now().UTC()

	t.Run("TRIG-090 every wait that can be received is, with its step, in one call", func(t *testing.T) {
		batch := make([]batchWait, 25)
		for i := range batch {
			batch[i] = mustCreateBatchWait(t, ctx, q, owner.ProjectID())
		}

		got, err := q.ReceiveEventsAndCompleteSteps(ctx, owner, waits(batch...), payload, now, "api-key:owner")
		require.NoError(t, err)

		assert.Equal(t, waits(batch...), got, "the received waits come back in the order they were given")
		for i := range batch {
			assert.Equal(t, waitRows{
				Trigger: domain.EventTriggerStatusReceived, Sender: "api-key:owner", Step: string(domain.StepCompleted),
				Response: `{"go": true}`, Output: `{"go": true}`, Received: true, Finished: true,
			}, readWaitRows(t, ctx, batch[i]), "wait %d", i)
		}
	})

	t.Run("TRIG-090 a wait that cannot be received is left waiting and the others are received", func(t *testing.T) {
		receivable := mustCreateBatchWait(t, ctx, q, owner.ProjectID())
		closed := mustCreateBatchWait(t, ctx, q, owner.ProjectID())
		finishedPipeline := mustCreateBatchWait(t, ctx, q, owner.ProjectID())
		endedStep := mustCreateBatchWait(t, ctx, q, owner.ProjectID())
		gated := mustCreateBatchWait(t, ctx, q, owner.ProjectID())

		_, err := testDB.Pool.Exec(ctx, `UPDATE event_triggers SET status = 'canceled' WHERE id = $1`, closed.wait.TriggerID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `UPDATE pipeline_runs SET status = 'failed', failure_reason = 'job_error' WHERE id = $1`, finishedPipeline.wfRunID)
		require.NoError(t, err)
		_, err = testDB.Pool.Exec(ctx, `UPDATE pipeline_step_runs SET status = 'completed' WHERE id = $1`, endedStep.wait.StepRunID)
		require.NoError(t, err)
		require.NoError(t, q.CreatePipelineStepApproval(ctx, &domain.PipelineStepApproval{
			ID: newID(), PipelineRunID: gated.wfRunID, PipelineStepRunID: gated.wait.StepRunID,
			Approvers: []string{"someone"}, Status: "pending", RequestedAt: now,
		}))

		got, err := q.ReceiveEventsAndCompleteSteps(ctx, owner,
			waits(closed, finishedPipeline, receivable, endedStep, gated), payload, now, "api-key:owner")
		require.NoError(t, err)

		assert.Equal(t, waits(receivable), got)
		assert.Equal(t, domain.EventTriggerStatusReceived, readWaitRows(t, ctx, receivable).Trigger)
		assert.Equal(t, domain.EventTriggerStatusCanceled, readWaitRows(t, ctx, closed).Trigger, "a closed wait stays closed")
		assert.Equal(t, domain.EventTriggerStatusWaiting, readWaitRows(t, ctx, finishedPipeline).Trigger,
			"the wait of a finished pipeline is not received")
		assert.Equal(t, domain.EventTriggerStatusWaiting, readWaitRows(t, ctx, endedStep).Trigger,
			"the wait of a step that ended is not received")
		gate := readWaitRows(t, ctx, gated)
		assert.Equal(t, domain.EventTriggerStatusWaiting, gate.Trigger, "an approval the event cannot give is not skipped")
		assert.Equal(t, string(domain.StepWaiting), gate.Step)
	})

	t.Run("DB-008 another project receives none of the waits and changes nothing", func(t *testing.T) {
		mine := mustCreateBatchWait(t, ctx, q, owner.ProjectID())
		before := readWaitRows(t, ctx, mine)

		got, err := q.ReceiveEventsAndCompleteSteps(ctx, other, waits(mine), payload, now, "api-key:other")
		require.NoError(t, err)

		assert.Empty(t, got)
		assert.Equal(t, before, readWaitRows(t, ctx, mine))
	})

	t.Run("TRIG-090 no waits is no statement and no error", func(t *testing.T) {
		got, err := q.ReceiveEventsAndCompleteSteps(ctx, owner, nil, payload, now, "api-key:owner")
		require.NoError(t, err)
		assert.Empty(t, got)
	})

	t.Run("TRIG-090 two sends over the same waits at once receive each wait once", func(t *testing.T) {
		batch := make([]batchWait, 40)
		for i := range batch {
			batch[i] = mustCreateBatchWait(t, ctx, q, owner.ProjectID())
		}
		reversed := make([]store.EventStepWait, len(batch))
		for i, w := range waits(batch...) {
			reversed[len(batch)-1-i] = w
		}

		var wg sync.WaitGroup
		var forward, backward []store.EventStepWait
		var forwardErr, backwardErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			forward, forwardErr = q.ReceiveEventsAndCompleteSteps(ctx, owner, waits(batch...), payload, now, "forward")
		}()
		go func() {
			defer wg.Done()
			backward, backwardErr = q.ReceiveEventsAndCompleteSteps(ctx, owner, reversed, payload, now, "backward")
		}()
		wg.Wait()

		require.NoError(t, forwardErr)
		require.NoError(t, backwardErr)
		assert.Len(t, forward, len(batch)-len(backward), "each wait was received by one of the sends")
		seen := map[string]int{}
		for _, w := range append(forward, backward...) {
			seen[w.TriggerID]++
		}
		assert.Len(t, seen, len(batch))
		for id, n := range seen {
			assert.Equal(t, 1, n, "wait %s", id)
		}
	})
}
