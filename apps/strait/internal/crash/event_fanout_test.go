//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

// eventFanoutRows is what a send of one event to many waiting pipeline runs leaves behind.
type eventFanoutRows struct {
	Waiting, Received int
	WaitingSteps      int
	// AfterStarts is how many job runs the steps after the waits have, over all pipeline runs.
	AfterStarts int
}

func readEventFanoutRows(ctx context.Context, t *testing.T, s *Stack) eventFanoutRows {
	t.Helper()
	var rows eventFanoutRows
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE e.status = 'waiting'),
		       count(*) FILTER (WHERE e.status = 'received'),
		       count(*) FILTER (WHERE w.status = 'waiting'),
		       (SELECT count(*) FROM runs r JOIN workflow_step_runs a ON a.id = r.workflow_step_run_id WHERE a.step_ref = 'after')
		FROM event_triggers e JOIN workflow_step_runs w ON w.id = e.workflow_step_run_id
		WHERE e.event_key LIKE 'fanout-k-%'`).Scan(&rows.Waiting, &rows.Received, &rows.WaitingSteps, &rows.AfterStarts))
	return rows
}

// TestEventPrefixSendKilledMidBatch kills the API after a prefix send marked its waits received and
// completed their steps and before the steps advanced. The waits and the workflows they release
// move in one transaction, so the kill leaves every wait waiting and no run started, and the sender,
// who got no answer, sends again: each wait is then resumed once, none twice and none lost.
func TestEventPrefixSendKilledMidBatch(t *testing.T) {
	const waits = 40
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	s := Start(t, Config{Processes: []ProcessSpec{{Name: "api", Mode: ModeAPI}, {Name: "worker-1", Mode: ModeWorker}}})
	api := s.Process("api")
	point := crashpoint.WorkflowAfterEventsReceived

	pipelineID := shapePipeline(ctx, t, s, "fanout", []map[string]any{
		{
			"step_ref": "wait", "step_type": string(domain.WorkflowStepTypeWaitForEvent),
			"event_key": "fanout-{{" + pipelineKeyField + "}}", "event_timeout_secs": 900,
		},
		{"step_ref": "after", "depends_on": []string{"wait"}},
	})
	runIDs := make([]string, waits)
	for i := range runIDs {
		id, err := s.TriggerPipeline(ctx, pipelineID, fmt.Sprintf("k-%03d", i))
		require.NoError(t, err)
		runIDs[i] = id
	}
	require.Equal(t, eventFanoutRows{Waiting: waits, WaitingSteps: waits}, readEventFanoutRows(ctx, t, s),
		"every pipeline run is parked on its own event")

	send := func(ctx context.Context) (resolved int, err error) {
		var answer struct {
			Resolved int `json:"resolved"`
		}
		_, err = s.post(ctx, "/v1/events/prefix/fanout-k-/send", "", map[string]any{"payload": map[string]any{"go": true}}, &answer)
		return answer.Resolved, err
	}

	t.Run("TRIG-090 a send killed after its waits were received and before their steps advanced leaves every wait waiting", func(t *testing.T) {
		require.NoError(t, api.Kill())
		require.NoError(t, waitExit(ctx, api))
		startArmed(ctx, t, api, point)

		_, err := send(ctx)
		require.Error(t, err, "the killed API answered")
		require.NoError(t, waitExit(ctx, api))
		assert.Equal(t, 1, api.CrashpointHits()[point], "the API never reached the kill point")

		assert.Equal(t, eventFanoutRows{Waiting: waits, WaitingSteps: waits}, readEventFanoutRows(ctx, t, s),
			"the kill left a wait received without its workflow moving, or a run started without its wait")
	})

	t.Run("TRIG-090 the send repeated resumes each wait once", func(t *testing.T) {
		require.NoError(t, api.Start(ctx))

		resolved, err := send(ctx)
		require.NoError(t, err)
		assert.Equal(t, waits, resolved)
		assert.Equal(t, eventFanoutRows{Received: waits, AfterStarts: waits}, readEventFanoutRows(ctx, t, s))

		again, err := send(ctx)
		require.NoError(t, err)
		assert.Zero(t, again, "a wait that was received is not resumed by a second send")

		accepted := make(map[string]string, len(runIDs))
		for i, id := range runIDs {
			accepted[fmt.Sprintf("k-%03d", i)] = id
		}
		report, err := s.WaitPipelinesFinished(ctx, accepted, recoveryBound)
		require.NoError(t, err)
		assert.Zero(t, report.Lost(), report.String())
		assert.Equal(t, eventFanoutRows{Received: waits, AfterStarts: waits}, readEventFanoutRows(ctx, t, s),
			"no wait was resumed twice")
		for key, n := range s.Endpoint.Effects() {
			assert.Equal(t, 1, n, "effects for job run %s", key)
		}
		assert.Len(t, s.Endpoint.Effects(), waits)
	})
}
