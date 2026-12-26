//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// triggersFanoutAnswer is what the dispatch route says about one delivery.
type triggersFanoutAnswer struct {
	EventID   string `json:"event_id"`
	Duplicate bool   `json:"duplicate"`
	Results   []struct {
		Target struct {
			ID string `json:"id"`
		} `json:"target"`
		Result domain.InboundEventResult `json:"result"`
		RunID  string                    `json:"run_id"`
	} `json:"results"`
}

// runsByTarget maps each job the delivery started to its run.
func (a triggersFanoutAnswer) runsByTarget() map[string]string {
	out := make(map[string]string, len(a.Results))
	for _, result := range a.Results {
		if result.Result == domain.InboundEventStarted {
			out[result.Target.ID] = result.RunID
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
	_, err := s.post(ctx, "/v2/event-sources", "", map[string]any{"project_id": s.ProjectID(), "name": "deploys"}, &source)
	require.NoError(t, err)
	jobs := make([]string, 3)
	for i := range jobs {
		jobs[i], err = s.CreateJob(ctx, JobSpec{Name: fmt.Sprintf("subscriber-%d", i)})
		require.NoError(t, err)
		_, err = s.post(ctx, "/v2/event-triggers", "",
			map[string]any{"event_source_id": source.ID, "target": map[string]any{"kind": "job", "id": jobs[i]}}, nil)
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
		_, err := s.post(ctx, "/v2/events", "", delivery, &answer)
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
	sending := tasks.New(t)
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

// TestTriggersSignedEventKilledBeforeCommit kills the API after a signed event took its replay claim
// and wrote its run, before the commit. The sender got no answer, so it sends the same event again.
func TestTriggersSignedEventKilledBeforeCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()

	s := Start(t, Config{})
	const secret = "whsec-crash-signed-event"
	var source struct {
		ID string `json:"id"`
	}
	_, err := s.post(ctx, "/v2/event-sources", "", map[string]any{
		"project_id": s.ProjectID(), "name": "signed",
		"signature_header": "X-Signature", "signature_algorithm": "hmac-sha256", "signature_secret": secret,
	}, &source)
	require.NoError(t, err)
	job, err := s.CreateJob(ctx, JobSpec{Name: "signed-subscriber"})
	require.NoError(t, err)
	_, err = s.post(ctx, "/v2/event-triggers", "",
		map[string]any{"event_source_id": source.ID, "target": map[string]any{"kind": "job", "id": job}}, nil)
	require.NoError(t, err)
	gate, err := s.HoldRelayAt(ctx, RelayPoint{
		table: "runs", timing: "AFTER INSERT", level: triggerRowLevel,
		when: fmt.Sprintf("WHEN (NEW.definition_id = '%s')", uuid.MustParse(job)),
	})
	require.NoError(t, err)

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(`{"version":1}`))
	signature := "sha256=" + hex.EncodeToString(mac.Sum(nil))
	deliver := func(ctx context.Context) (triggersFanoutAnswer, int, error) {
		var answer triggersFanoutAnswer
		status, err := s.postWithHeader(ctx, "/v2/events", http.Header{"X-Signature": {signature}}, map[string]any{
			"source": "signed", "project_id": s.ProjectID(), "payload": map[string]any{"version": 1},
		}, &answer)
		return answer, status, err
	}

	api := s.Process("api")
	sending := tasks.New(t)
	var lost error
	sending.Go(func() { _, _, lost = deliver(ctx) })
	backend, err := gate.WaitHeld(ctx)
	require.NoError(t, err)
	require.NoError(t, api.Kill())
	sending.Wait()
	require.Error(t, lost, "the killed API answered")
	require.NoError(t, gate.Remove(ctx))
	require.NoError(t, s.WaitBackendGone(ctx, backend))
	require.NoError(t, api.Start(ctx))

	t.Run("TRIG-126 a signed event killed before its commit starts its run on the retry", func(t *testing.T) {
		answer, _, err := deliver(ctx)
		require.NoError(t, err)
		started := answer.runsByTarget()
		require.Len(t, started, 1)

		_, replay, err := deliver(ctx)
		require.Error(t, err)
		assert.Equal(t, http.StatusUnauthorized, replay)

		runID := started[job]
		report, err := s.WaitFinished(ctx, map[string]string{runID: runID}, recoveryBound)
		require.NoError(t, err)
		assert.Equal(t, 1, report.ByStatus[domain.RunStateCompleted], report.String())
	})
}
