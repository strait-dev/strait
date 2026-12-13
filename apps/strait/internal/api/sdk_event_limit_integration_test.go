//go:build integration

package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestIntegration_SDKEventTriggerLimit pins the event_triggers limit of USAGE_LIMITS on the
// two SDK calls that open an event wait.
func TestIntegration_SDKEventTriggerLimit(t *testing.T) {
	f := newSpawnFixture(t, `{"default":{"event_triggers":2}}`)
	refused := func(t *testing.T, w *httptest.ResponseRecorder) {
		t.Helper()
		assert.Equal(t, http.StatusTooManyRequests, w.Code, w.Body.String())
		assert.Contains(t, w.Body.String(), `"limit_exceeded"`)
		assert.Contains(t, w.Body.String(), `event_triggers`)
	}
	waitForEvent := func(t *testing.T, runID string) *httptest.ResponseRecorder {
		t.Helper()
		return f.call(t, runID, "wait-for-event", `{"event_key":"order:`+runID+`"}`)
	}
	reset := func(t *testing.T) {
		t.Helper()
		_, err := f.db.Pool.Exec(context.Background(), `UPDATE event_triggers SET status = 'canceled' WHERE status = 'waiting'`)
		require.NoError(t, err)
	}

	t.Run("USE-124 at the limit an awaited spawn and a wait are refused and write nothing", func(t *testing.T) {
		reset(t)
		first := f.newParent(t)
		f.mustSpawn(t, first.ID)
		require.Equal(t, http.StatusOK, waitForEvent(t, f.newParent(t).ID).Code)

		spawner, waiter := f.newParent(t), f.newParent(t)
		refused(t, f.spawn(t, spawner.ID))
		refused(t, waitForEvent(t, waiter.ID))

		assert.Equal(t, awaitedWrites{Parent: domain.RunStateRunning}, f.read(t, spawner.ID))
		assert.Equal(t, awaitedWrites{Parent: domain.RunStateRunning}, f.read(t, waiter.ID))
	})

	t.Run("USE-043 spawns at limit minus one: exactly one succeeds", func(t *testing.T) {
		reset(t)
		f.mustSpawn(t, f.newParent(t).ID)
		parents := make([]*domain.JobRun, 6)
		for i := range parents {
			parents[i] = f.newParent(t)
		}

		codes := make([]int, len(parents))
		var wg conc.WaitGroup
		for i, parent := range parents {
			wg.Go(func() { codes[i] = f.spawn(t, parent.ID).Code })
		}
		wg.Wait()

		var created int
		for _, code := range codes {
			if code == http.StatusCreated {
				created++
				continue
			}
			assert.Equal(t, http.StatusTooManyRequests, code)
		}
		assert.Equal(t, 1, created)
	})

	// A workflow step has no caller to refuse, so its waits must not use up the room SDK calls have.
	t.Run("USE-124 waits of workflow steps do not count toward the limit", func(t *testing.T) {
		reset(t)
		for _, triggerType := range []string{domain.TriggerTypeEvent, domain.TriggerTypeSleep, domain.TriggerTypeEvent} {
			id := uuid.Must(uuid.NewV7()).String()
			require.NoError(t, f.q.CreateEventTrigger(context.Background(), &domain.EventTrigger{
				ID: id, EventKey: "step:" + id, ProjectID: f.job.ProjectID, SourceType: domain.EventSourceWorkflowStep,
				TriggerType: triggerType, Status: domain.EventTriggerStatusWaiting, TimeoutSecs: 3600,
				RequestedAt: time.Now(), ExpiresAt: time.Now().Add(time.Hour),
			}))
		}

		f.mustSpawn(t, f.newParent(t).ID)
		w := waitForEvent(t, f.newParent(t).ID)
		assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
		refused(t, waitForEvent(t, f.newParent(t).ID))
	})
}
