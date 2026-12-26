package events

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// recordingClearer clears projects, slowly, and fails while failures > 0.
type recordingClearer struct {
	delay    time.Duration
	failures int
	cleared  []string
}

func (c *recordingClearer) ClearProject(ctx context.Context, projectID string) error {
	select {
	case <-time.After(c.delay):
	case <-ctx.Done():
		return ctx.Err()
	}
	if c.failures > 0 {
		c.failures--
		return errors.New("redis write timed out")
	}
	c.cleared = append(c.cleared, projectID)
	return nil
}

// A role change reaches the relay whether or not the server that made it lived to
// clear Redis. The relay clears it itself, so the API servers do not.
func TestRelayClearsTheProjectOfARoleChange_EVT344(t *testing.T) {
	t.Parallel()
	project := testutil.ID("relay-clear-project")
	role := func(id string) store.OutboxEvent {
		return barrierEvent(project, "project_role", fmt.Sprintf(`{"project_id":%q,"version":4}`, id))
	}
	due := func(memory *relayMemory, id string) {
		past := time.Now().Add(-time.Second)
		outcome := memory.outcomes[id]
		outcome.NextAttemptAt = &past
		memory.outcomes[id] = outcome
	}

	t.Run("the project is cleared once for the changes of a pass, then the servers are told", func(t *testing.T) {
		t.Parallel()
		memory, clearer := newRelayMemory(), &recordingClearer{}
		memory.events = []store.OutboxEvent{role("p"), role("q"), role("p")}
		relay, sinks := newTestRelay(t, memory, func(c *Config) { c.Permissions = clearer })

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []string{"p", "q"}, clearer.cleared)
		assert.Equal(t, []string{"permission_project_cleared/p", "permission_project_cleared/q", "permission_project_cleared/p"}, sinks.invalidations)
	})

	t.Run("a clearing that failed is done again, and no server is told before", func(t *testing.T) {
		t.Parallel()
		memory, clearer := newRelayMemory(), &recordingClearer{failures: 1}
		event := role("p")
		memory.events = []store.OutboxEvent{event}
		relay, sinks := newTestRelay(t, memory, func(c *Config) { c.Permissions, c.MaxAttempts = clearer, 1 })

		require.NoError(t, relay.Drain(t.Context()))
		assert.False(t, memory.published[event.ID])
		assert.Empty(t, sinks.invalidations)

		due(memory, event.ID)
		require.NoError(t, relay.Drain(t.Context()))
		assert.True(t, memory.published[event.ID])
		assert.Equal(t, []string{"p"}, clearer.cleared)
		assert.Equal(t, []string{"permission_project_cleared/p"}, sinks.invalidations)
	})

	t.Run("slow clearings are held to the budget of the pass", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			memory, clearer := newRelayMemory(), &recordingClearer{delay: 40 * time.Millisecond}
			for i := range 10 {
				memory.events = append(memory.events, role(fmt.Sprintf("p%d", i)))
			}
			relay, _ := newTestRelay(t, memory, func(c *Config) {
				c.Permissions, c.BarrierPassBudget = clearer, 100*time.Millisecond
			})
			started := time.Now()

			require.NoError(t, relay.Drain(t.Context()))

			assert.Equal(t, 100*time.Millisecond, time.Since(started))
			assert.Equal(t, []string{"p0", "p1"}, clearer.cleared)
		})
	})

	t.Run("without a clearer every server is asked to clear", func(t *testing.T) {
		t.Parallel()
		memory := newRelayMemory()
		memory.events = []store.OutboxEvent{role("p")}
		relay, sinks := newTestRelay(t, memory)

		require.NoError(t, relay.Drain(t.Context()))

		assert.Equal(t, []string{"permission_project/p"}, sinks.invalidations)
	})
}
