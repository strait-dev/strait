//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// triggersFanoutAnswer is what the dispatch route says about one delivery.
type triggersFanoutAnswer struct {
	EventID   string                       `json:"event_id"`
	Duplicate bool                         `json:"duplicate"`
	Results   []domain.InboundEventOutcome `json:"results"`
}

// runsByTarget maps each job the delivery started to its run.
func (a triggersFanoutAnswer) runsByTarget() map[string]string {
	out := make(map[string]string, len(a.Results))
	for _, result := range a.Results {
		if result.Result == domain.InboundEventStarted {
			out[result.TargetID] = result.RunID
		}
	}
	return out
}

// TestTriggersFanoutKilledBetweenTargets kills the API while an event with three
// subscribers has created the run of one and is creating the next. The sender
// got no answer, so it delivers the event again.
func TestTriggersFanoutKilledBetweenTargets(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()

	s := Start(t, Config{})
	var source struct {
		ID string `json:"id"`
	}
	_, err := s.post(ctx, "/v1/event-sources", "", map[string]any{"project_id": s.ProjectID(), "name": "deploys"}, &source)
	require.NoError(t, err)
	jobs := make([]string, 3)
	for i := range jobs {
		jobs[i], err = s.CreateJob(ctx, JobSpec{Name: fmt.Sprintf("subscriber-%d", i)})
		require.NoError(t, err)
		_, err = s.post(ctx, "/v1/event-sources/"+source.ID+"/subscribe", "",
			map[string]any{"target_type": "job", "target_id": jobs[i]}, nil)
		require.NoError(t, err)
	}
	// The middle subscription is the second target in either listing order.
	gate, err := s.HoldRelayAt(ctx, RelayPoint{
		table: "runs", timing: "AFTER INSERT", level: triggerRowLevel,
		when: fmt.Sprintf("WHEN (NEW.definition_id = '%s')", uuid.MustParse(jobs[1])),
	})
	require.NoError(t, err)

	delivery := map[string]any{
		"source": "deploys", "project_id": s.ProjectID(), "dedupe_key": "deploy-1",
		"payload": map[string]any{"version": 1},
	}
	deliver := func(ctx context.Context) (triggersFanoutAnswer, error) {
		var answer triggersFanoutAnswer
		_, err := s.post(ctx, "/v1/events/dispatch", "", delivery, &answer)
		return answer, err
	}
	count := func(t *testing.T, query string) int {
		t.Helper()
		var n int
		require.NoError(t, s.DB.QueryRow(ctx, query, s.ProjectID()).Scan(&n))
		return n
	}
	const countRuns = `SELECT count(*) FROM runs WHERE project_id = $1`
	const countEvents = `SELECT count(*) FROM events WHERE project_id = $1`

	api := s.Process("api")
	var sending conc.WaitGroup
	var lost error
	sending.Go(func() { _, lost = deliver(ctx) })
	backend, err := gate.WaitHeld(ctx)
	require.NoError(t, err)
	require.NoError(t, api.Kill())
	sending.Wait()
	require.Error(t, lost, "the killed API answered")

	require.NoError(t, gate.Remove(ctx))
	require.NoError(t, s.WaitBackendGone(ctx, backend))
	runsAfterKill, eventsAfterKill := count(t, countRuns), count(t, countEvents)
	require.NoError(t, api.Start(ctx))

	first, err := deliver(ctx)
	require.NoError(t, err)
	second, err := deliver(ctx)
	require.NoError(t, err)

	t.Run("TRIG-087 a dispatch killed between two targets starts each target once on redelivery", func(t *testing.T) {
		assert.Zero(t, runsAfterKill, "runs commit with their event")
		assert.Zero(t, eventsAfterKill)

		assert.False(t, first.Duplicate)
		started := first.runsByTarget()
		require.Len(t, started, len(jobs))

		assert.True(t, second.Duplicate)
		assert.Equal(t, first.EventID, second.EventID)
		assert.Equal(t, started, second.runsByTarget())

		assert.Equal(t, len(jobs), count(t, countRuns))
		assert.Equal(t, 1, count(t, countEvents))
		accepted := make(map[string]string, len(started))
		for _, runID := range started {
			accepted[runID] = runID
		}
		report, err := s.WaitFinished(ctx, accepted, recoveryBound)
		require.NoError(t, err)
		assert.Equal(t, len(jobs), report.ByStatus[domain.RunStateCompleted], report.String())
		for _, runID := range started {
			assert.Len(t, s.Endpoint.CallsFor(runID), 1, "calls of run %s", runID)
		}
	})
}
