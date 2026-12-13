//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil"
)

// TestApprovalAndEventWaitSurviveACrash kills every process while an approval
// decision, and while the creation, the receipt and the timeout of an event wait,
// are committing. What follows from each change must come from the committed
// event alone.
func TestApprovalAndEventWaitSurviveACrash(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	server, err := testutil.SetupTestClickHouse(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, server.Terminate(context.WithoutCancel(ctx))) })

	s := Start(t, Config{
		Processes: RelayProcesses(nil),
		Endpoint:  EndpointConfig{Dedupe: true},
		Env: map[string]string{
			"CLICKHOUSE_ENABLED":        "true",
			"CLICKHOUSE_URL":            server.URL,
			"CLICKHOUSE_DATABASE":       testutil.TestClickHouseDatabase,
			"CLICKHOUSE_EXPORT_ENABLED": "true",
			// What a process only buffers dies with it.
			"CLICKHOUSE_FLUSH_INTERVAL": "1h",
			"REAPER_INTERVAL":           "1s",
		},
	})
	stack := relayStack{Stack: s, a: s.Process("relay-a"), b: s.Process("relay-b")}
	processes := []*Process{s.Process("api"), stack.a, stack.b}
	analytics, err := s.ReadAnalytics(server.URL, testutil.TestClickHouseDatabase)
	require.NoError(t, err)

	killAll := func(t *testing.T, gate *RelayGate) {
		t.Helper()
		backend, err := gate.WaitHeld(ctx)
		require.NoError(t, err)
		for _, p := range processes {
			require.NoError(t, p.Kill())
		}
		require.NoError(t, gate.Release(ctx))
		require.NoError(t, s.WaitBackendGone(ctx, backend))
	}
	restart := func(t *testing.T) {
		t.Helper()
		for _, p := range processes {
			require.NoError(t, p.Start(ctx))
		}
	}

	t.Run("PIPE-112 EVT-220 the decision reaches analytics although every process died with its commit", func(t *testing.T) {
		pipeline, err := s.CreatePipeline(ctx, PipelineSpec{Name: "approval-crash", Approval: true})
		require.NoError(t, err)
		runID, err := s.TriggerPipeline(ctx, pipeline.ID, uuid.NewString())
		require.NoError(t, err)
		var approvalID string
		require.Eventually(t, func() bool {
			return s.DB.QueryRow(ctx,
				`SELECT id FROM workflow_step_approvals WHERE workflow_run_id = $1 AND status = 'pending'`,
				runID).Scan(&approvalID) == nil
		}, time.Minute, 100*time.Millisecond)

		gate := stack.holdAt(ctx, t, AtApprovalDecision())
		var approving conc.WaitGroup
		// The call cannot be answered: the API dies while it commits.
		approving.Go(func() { _ = s.ApproveStep(ctx, runID, StepApprove) })
		killAll(t, gate)
		approving.Wait()

		var status string
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT status FROM workflow_step_approvals WHERE id = $1`, approvalID).Scan(&status))
		require.Equal(t, "approved", status, "the decision committed with no process alive")

		restart(t)

		require.NoError(t, analytics.WaitRow(ctx, RelayFailoverBound, "the approved row", func(ctx context.Context) (int, error) {
			return analytics.ApprovalRows(ctx, s.projectID, approvalID, "approved")
		}))
		pending, err := analytics.ApprovalRows(ctx, s.projectID, approvalID, "pending")
		require.NoError(t, err)
		assert.GreaterOrEqual(t, pending, 1, "the request itself")
	})

	t.Run("PIPE-102 EVT-220 the wait is announced although every process died with its commit", func(t *testing.T) {
		receiver := s.StartNotifyReceiver()
		pipelineID, err := s.CreateWaitPipeline(ctx, "wait-crash", receiver.URL)
		require.NoError(t, err)

		gate := stack.holdAt(ctx, t, AtWaitCreation())
		triggerCtx, stopTriggering := context.WithCancel(ctx)
		var triggering conc.WaitGroup
		triggering.Go(func() { _, _ = s.TriggerPipeline(triggerCtx, pipelineID, uuid.NewString()) })
		killAll(t, gate)
		stopTriggering()
		triggering.Wait()

		var triggerID string
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT id FROM event_triggers WHERE event_key = $1`, "wait-crash-key").
			Scan(&triggerID), "the wait committed with no process alive")
		assert.Empty(t, receiver.Received(triggerID))

		restart(t)

		require.NoError(t, receiver.WaitReceived(ctx, triggerID, RelayFailoverBound))
		require.NoError(t, analytics.WaitRow(ctx, RelayFailoverBound, "the waiting row", func(ctx context.Context) (int, error) {
			return analytics.WaitRows(ctx, s.projectID, triggerID, "waiting")
		}))
		var deliveries int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*) FROM webhook_deliveries WHERE event_trigger_id = $1`, triggerID).Scan(&deliveries))
		assert.Equal(t, 1, deliveries)
	})
	startWait := func(t *testing.T, name string) (triggerID string) {
		t.Helper()
		pipelineID, err := s.CreateWaitPipeline(ctx, name, s.StartNotifyReceiver().URL)
		require.NoError(t, err)
		_, err = s.TriggerPipeline(ctx, pipelineID, uuid.NewString())
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return s.DB.QueryRow(ctx, `SELECT id FROM event_triggers WHERE event_key = $1 AND status = 'waiting'`,
				name+"-key").Scan(&triggerID) == nil
		}, time.Minute, 100*time.Millisecond)
		return triggerID
	}
	closedRowArrives := func(t *testing.T, triggerID, status string) {
		t.Helper()
		var committed string
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT status FROM event_triggers WHERE id = $1`, triggerID).Scan(&committed))
		require.Equal(t, status, committed, "the change committed with no process alive")

		restart(t)

		require.NoError(t, analytics.WaitRow(ctx, RelayFailoverBound, "the "+status+" row", func(ctx context.Context) (int, error) {
			return analytics.WaitRows(ctx, s.projectID, triggerID, status)
		}))
	}

	t.Run("EVT-220 the receipt reaches analytics although every process died with its commit", func(t *testing.T) {
		triggerID := startWait(t, "receipt-crash")

		gate := stack.holdAt(ctx, t, AtWaitClosing("received"))
		sendCtx, stopSending := context.WithCancel(ctx)
		var sending conc.WaitGroup
		// The call cannot be answered: the API dies while it commits.
		sending.Go(func() { _ = s.SendEvent(sendCtx, "receipt-crash-key") })
		killAll(t, gate)
		stopSending()
		sending.Wait()

		closedRowArrives(t, triggerID, "received")
	})

	t.Run("EVT-220 the timeout reaches analytics although every process died with its commit", func(t *testing.T) {
		triggerID := startWait(t, "timeout-crash")

		gate := stack.holdAt(ctx, t, AtWaitClosing("timed_out"))
		require.NoError(t, s.ExpireWait(ctx, triggerID))
		killAll(t, gate)

		closedRowArrives(t, triggerID, "timed_out")
	})
}
